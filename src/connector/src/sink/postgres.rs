// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use itertools::Itertools;
use phf::phf_set;
use risingwave_common::array::{Op, StreamChunk};
use risingwave_common::catalog::Schema;
use risingwave_common::row::{Row, RowExt};
use risingwave_common::util::iter_util::ZipEqFast;
use serde::Deserialize;
use serde_with::{DisplayFromStr, serde_as};
use simd_json::prelude::ArrayTrait;
use thiserror_ext::AsReport;
use tokio_postgres::types::{Kind as PgKind, Type as PgType};

use super::{
    LogSinker, SINK_TYPE_APPEND_ONLY, SINK_TYPE_OPTION, SINK_TYPE_UPSERT, SinkError, SinkLogReader,
};
use crate::connector_common::{
    PgConnectionConfig, PostgresExternalTable, SslMode, TcpKeepaliveConfig, create_pg_client,
};
use crate::enforce_secret::EnforceSecret;
use crate::parser::scalar_adapter::{ScalarAdapter, validate_pg_type_to_rw_type};
use crate::sink::log_store::{LogStoreReadItem, TruncateOffset};
use crate::sink::postgres_log::{
    BatchCounts, LOG_SEVERITY_ERROR, LOG_SEVERITY_INFO, call_log_function, event_content,
    log_statement, parse_log_function_name, upsert_writes,
};
use crate::sink::postgres_pool::{DEFAULT_POOL_MAX_SIZE, PgPool, PgPooledClient};
use crate::sink::sink_group::{SINK_ORDER_LAST, SinkGroupMember, SinkGroupRegistry};
use crate::sink::{Result, Sink, SinkParam, SinkWriterParam};

pub const POSTGRES_SINK: &str = "postgres";

/// Whether the properties of a sink are those of a Postgres sink with a log function, which logs
/// the drop of the sink (see [`crate::sink::postgres_log`]).
pub fn has_log_function(properties: &BTreeMap<String, String>) -> bool {
    properties
        .get(crate::sink::CONNECTOR_TYPE_KEY)
        .is_some_and(|connector| connector.eq_ignore_ascii_case(POSTGRES_SINK))
        && properties.contains_key(crate::sink::postgres_log::LOG_FUNCTION_OPTION)
}

/// Number of times a chunk is written again after a connection failure before the sink fails.
const MAX_RECONNECT_RETRIES: u32 = 5;
const RECONNECT_BASE_BACKOFF: Duration = Duration::from_millis(200);

const CHECK_FOREIGN_KEY_SQL: &str = r#"
    SELECT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1
          AND t.relname = $2
          AND c.contype = 'f'
    )
"#;

const CHECK_PRIMARY_KEY_SQL: &str = r#"
    SELECT EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class t ON t.oid = i.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1
          AND t.relname = $2
          AND i.indisprimary
    )
"#;

#[serde_as]
#[derive(Clone, Debug, Deserialize)]
pub struct PostgresConfig {
    pub host: String,
    #[serde_as(as = "DisplayFromStr")]
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub table: String,
    #[serde(default = "default_schema")]
    pub schema: String,
    #[serde(default = "Default::default")]
    pub ssl_mode: SslMode,
    #[serde(rename = "ssl.root.cert")]
    pub ssl_root_cert: Option<String>,
    #[serde(default = "default_max_batch_rows")]
    #[serde_as(as = "DisplayFromStr")]
    pub max_batch_rows: usize,
    pub r#type: String, // accept "append-only" or "upsert"
    #[serde(default, rename = "tcp.keepalive.enable")]
    #[serde_as(as = "DisplayFromStr")]
    pub tcp_keepalive_enable: bool,

    #[serde(flatten)]
    pub tcp_keepalive: Option<TcpKeepaliveConfig>,

    /// The group of the sink, set by the frontend from the connection of the sink. The sinks of
    /// a group share a connection pool and can be ordered with `sink_order`.
    #[serde(default)]
    pub sink_group: Option<String>,
    /// `last`: write the data of an epoch after the other sinks of the group have committed it.
    #[serde(default)]
    pub sink_order: Option<String>,
    /// Maximum number of connections of the pool shared by the sinks of the group.
    #[serde(default, rename = "pool.max_size")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub pool_max_size: Option<usize>,
    /// A function that the sink calls after each committed batch, with a severity and the
    /// number of rows written (see [`crate::sink::postgres_log`]). Usually set in the connection
    /// of the group.
    #[serde(default)]
    pub log_function: Option<String>,
    /// How the rows of a chunk are written (`write_mode`): one statement per row (`row`, the
    /// default), or one statement per chunk and per kind of write, with one array parameter per
    /// column (`batch`). Also accepted in the connection of the group; the value of the sink
    /// wins.
    #[serde(default)]
    pub write_mode: PostgresWriteMode,

    #[serde(flatten)]
    pub unknown_fields: std::collections::HashMap<String, String>,
}

/// The option of a Postgres sink, or of its connection, that chooses how the rows are written.
pub const WRITE_MODE_OPTION: &str = "write_mode";

/// How a Postgres sink writes the rows of a chunk (`write_mode`).
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PostgresWriteMode {
    /// One prepared statement per row, all pipelined in the transaction of the chunk.
    #[default]
    Row,
    /// One prepared statement per chunk and per kind of write (deletes, then upserts or inserts),
    /// with one array parameter per column, expanded by `unnest`.
    Batch,
}

impl PostgresWriteMode {
    /// Parses the value of `write_mode`, for the check of a connection.
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "row" => Ok(Self::Row),
            "batch" => Ok(Self::Batch),
            _ => Err(anyhow!(
                "`{WRITE_MODE_OPTION}` must be `row` or `batch`, got `{value}`"
            )),
        }
    }
}

crate::impl_sink_unknown_fields!(PostgresConfig);

impl EnforceSecret for PostgresConfig {
    const ENFORCE_SECRET_PROPERTIES: phf::Set<&'static str> = phf_set! {
        "password", "ssl.root.cert"
    };
}

fn default_max_batch_rows() -> usize {
    1024
}

fn default_schema() -> String {
    "public".to_owned()
}

fn tcp_keepalive_from_config(config: &PostgresConfig) -> Option<TcpKeepaliveConfig> {
    if config.tcp_keepalive_enable {
        config
            .tcp_keepalive
            .clone()
            .or_else(|| Some(TcpKeepaliveConfig::default()))
    } else {
        None
    }
}

async fn ensure_no_foreign_key(config: &PostgresConfig) -> Result<()> {
    let pg_conn = config.pg_connection_config();
    let client = create_pg_client(&pg_conn, tcp_keepalive_from_config(config)).await?;

    ensure_no_foreign_key_with_client(&client, &config.schema, &config.table).await
}

async fn ensure_no_foreign_key_with_client(
    client: &tokio_postgres::Client,
    schema: &str,
    table: &str,
) -> Result<()> {
    let has_foreign_key = client
        .query_one(CHECK_FOREIGN_KEY_SQL, &[&schema, &table])
        .await
        .context("failed to check foreign key constraints")?
        .get::<_, bool>(0);

    if has_foreign_key {
        return Err(SinkError::Config(anyhow!(
            "Postgres sink does not support target table \"{}\".\"{}\" with foreign key constraints. Please remove foreign key constraints from the target table or choose a different sink table.",
            schema,
            table,
        )));
    }

    Ok(())
}

async fn ensure_primary_key_with_client(
    client: &tokio_postgres::Client,
    schema: &str,
    table: &str,
) -> Result<()> {
    let has_primary_key = client
        .query_one(CHECK_PRIMARY_KEY_SQL, &[&schema, &table])
        .await
        .context("failed to check the primary key")?
        .get::<_, bool>(0);

    if !has_primary_key {
        return Err(SinkError::Config(anyhow!(
            "Postgres table should define the primary key for non-append-only tables"
        )));
    }

    Ok(())
}

/// The type that decides how the values of a column are encoded: the base type of a domain, the
/// type itself otherwise.
fn encoding_type(ty: &PgType) -> PgType {
    match ty.kind() {
        PgKind::Domain(base) => encoding_type(base),
        _ => ty.clone(),
    }
}

impl PostgresConfig {
    pub fn from_btreemap(properties: BTreeMap<String, String>) -> Result<Self> {
        let config =
            serde_json::from_value::<PostgresConfig>(serde_json::to_value(properties).unwrap())
                .map_err(|e| SinkError::Config(anyhow!(e)))?;
        if config.r#type != SINK_TYPE_APPEND_ONLY && config.r#type != SINK_TYPE_UPSERT {
            return Err(SinkError::Config(anyhow!(
                "`{}` must be {}, or {}",
                SINK_TYPE_OPTION,
                SINK_TYPE_APPEND_ONLY,
                SINK_TYPE_UPSERT
            )));
        }
        if let Some(order) = &config.sink_order {
            if order != SINK_ORDER_LAST {
                return Err(SinkError::Config(anyhow!(
                    "`sink_order` must be `{}`",
                    SINK_ORDER_LAST
                )));
            }
            if config.sink_group.is_none() {
                return Err(SinkError::Config(anyhow!(
                    "`sink_order` requires the sink to use a connection (`connection = <name>`)"
                )));
            }
        }
        if config.pool_max_size == Some(0) {
            return Err(SinkError::Config(anyhow!(
                "`pool.max_size` must be greater than 0"
            )));
        }
        config.quoted_log_function()?;
        Ok(config)
    }

    /// The quoted name of the log function, if any.
    pub fn quoted_log_function(&self) -> Result<Option<String>> {
        self.log_function
            .as_deref()
            .map(parse_log_function_name)
            .transpose()
            .map_err(SinkError::Config)
    }

    pub fn is_last_in_group(&self) -> bool {
        self.sink_order.as_deref() == Some(SINK_ORDER_LAST)
    }

    pub fn pg_connection_config(&self) -> PgConnectionConfig {
        PgConnectionConfig {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            password: self.password.clone(),
            database: self.database.clone(),
            ssl_mode: self.ssl_mode.clone(),
            ssl_root_cert: self.ssl_root_cert.clone(),
        }
    }
}

#[derive(Debug)]
pub struct PostgresSink {
    pub config: PostgresConfig,
    /// The name of the sink, for the events of the log function.
    sink_name: String,
    schema: Schema,
    pk_indices: Vec<usize>,
    is_append_only: bool,
}

impl PostgresSink {
    pub fn new(
        config: PostgresConfig,
        sink_name: String,
        schema: Schema,
        pk_indices: Vec<usize>,
        is_append_only: bool,
    ) -> Result<Self> {
        Ok(Self {
            config,
            sink_name,
            schema,
            pk_indices,
            is_append_only,
        })
    }

    /// Checks the target table of the sink.
    async fn validate_target(&self) -> Result<()> {
        if !self.is_append_only && self.pk_indices.is_empty() {
            return Err(SinkError::Config(anyhow!(
                "Primary key not defined for upsert Postgres sink (please define in `primary_key` field)"
            )));
        }

        ensure_no_foreign_key(&self.config).await?;

        // Verify our sink schema is compatible with Postgres
        {
            let pg_conn = self.config.pg_connection_config();
            let pg_table = PostgresExternalTable::connect(
                &pg_conn,
                &self.config.schema,
                &self.config.table,
                self.is_append_only,
                None,
            )
            .await
            .context(format!(
                "failed to connect to database: {}, schema: {}, table: {}",
                self.config.database, self.config.schema, self.config.table
            ))?;

            // Check that names and types match, order of columns doesn't matter.
            {
                let pg_columns = pg_table.column_descs();
                let sink_columns = self.schema.fields();
                if pg_columns.len() < sink_columns.len() {
                    return Err(SinkError::Config(anyhow!(
                        "Column count mismatch: Postgres table has {} columns, but sink schema has {} columns, sink should have less or equal columns to the Postgres table",
                        pg_columns.len(),
                        sink_columns.len()
                    )));
                }

                let pg_columns_lookup = pg_columns
                    .iter()
                    .map(|c| (c.name.clone(), c.data_type.clone()))
                    .collect::<BTreeMap<_, _>>();
                for sink_column in sink_columns {
                    let pg_column = pg_columns_lookup.get(&sink_column.name);
                    match pg_column {
                        None => {
                            return Err(SinkError::Config(anyhow!(
                                "Column `{}` not found in Postgres table `{}`",
                                sink_column.name,
                                self.config.table
                            )));
                        }
                        Some(pg_column) => {
                            if !validate_pg_type_to_rw_type(pg_column, &sink_column.data_type()) {
                                return Err(SinkError::Config(anyhow!(
                                    "Column `{}` in Postgres table `{}` has type `{}`, but sink schema defines it as type `{}`",
                                    sink_column.name,
                                    self.config.table,
                                    pg_column,
                                    sink_column.data_type()
                                )));
                            }
                        }
                    }
                }
            }

            // check that pk matches
            {
                let pg_pk_names = pg_table.pk_names();
                let sink_pk_names = self
                    .pk_indices
                    .iter()
                    .map(|i| &self.schema.fields()[*i].name)
                    .collect::<HashSet<_>>();
                if pg_pk_names.len() != sink_pk_names.len() {
                    return Err(SinkError::Config(anyhow!(
                        "Primary key mismatch: Postgres table has primary key on columns {:?}, but sink schema defines primary key on columns {:?}",
                        pg_pk_names,
                        sink_pk_names
                    )));
                }
                for name in pg_pk_names {
                    if !sink_pk_names.contains(name) {
                        return Err(SinkError::Config(anyhow!(
                            "Primary key mismatch: Postgres table has primary key on column `{}`, but sink schema does not define it as a primary key",
                            name
                        )));
                    }
                }
            }
        }

        if self.config.write_mode == PostgresWriteMode::Batch {
            self.validate_batch_statements().await?;
        }

        Ok(())
    }

    /// `write_mode = 'batch'`: checks that every column can be sent as an array, and that Postgres
    /// accepts the statements, at the creation of the sink.
    async fn validate_batch_statements(&self) -> Result<()> {
        let client = create_pg_client(
            &self.config.pg_connection_config(),
            tcp_keepalive_from_config(&self.config),
        )
        .await?;
        let insert_sql = create_insert_sql(&self.schema, &self.config.schema, &self.config.table);
        let schema_types = client
            .prepare(&insert_sql)
            .await
            .context("failed to prepare the insert statement")?
            .params()
            .iter()
            .map(encoding_type)
            .collect_vec();
        let batch =
            BatchStatements::new(&self.schema, &self.config, &self.pk_indices, &schema_types)?;
        let statements = if self.is_append_only {
            vec![&batch.insert]
        } else {
            vec![&batch.delete, &batch.upsert]
        };
        for sql in statements {
            client
                .prepare(sql)
                .await
                .with_context(|| format!("failed to prepare the batch statement: {sql}"))?;
        }
        Ok(())
    }

    /// Calls the log function of the sink, if any, with an event of the sink (see
    /// [`crate::sink::postgres_log`]).
    async fn log_event(
        &self,
        severity: &str,
        event: &str,
        error: Option<&str>,
    ) -> anyhow::Result<()> {
        let Some(log_function) = self.config.quoted_log_function()? else {
            return Ok(());
        };
        let table = format!("{}.{}", self.config.schema, self.config.table);
        let mut fields = vec![("sink", self.sink_name.as_str()), ("table", table.as_str())];
        if let Some(error) = error {
            fields.push(("error", error));
        }
        let client = create_pg_client(
            &self.config.pg_connection_config(),
            tcp_keepalive_from_config(&self.config),
        )
        .await?;
        call_log_function(
            &client,
            &log_function,
            severity,
            &event_content(event, &fields),
        )
        .await
    }

    /// Logs that the sink is dropped, before it stops. Called by the meta node; a failure is only
    /// reported, the sink is dropped anyway.
    pub async fn log_dropped(&self) {
        if let Err(e) = self.log_event(LOG_SEVERITY_INFO, "dropped", None).await {
            tracing::warn!(
                error = %e.as_report(),
                sink = %self.sink_name,
                "failed to log the drop of a postgres sink"
            );
        }
    }
}

impl EnforceSecret for PostgresSink {
    fn enforce_secret<'a>(
        prop_iter: impl Iterator<Item = &'a str>,
    ) -> crate::error::ConnectorResult<()> {
        for prop in prop_iter {
            PostgresConfig::enforce_one(prop)?;
        }
        Ok(())
    }
}

impl TryFrom<SinkParam> for PostgresSink {
    type Error = SinkError;

    fn try_from(param: SinkParam) -> std::result::Result<Self, Self::Error> {
        let schema = param.schema();
        let pk_indices = param.downstream_pk_or_empty();
        let config = PostgresConfig::from_btreemap(param.properties)?;
        PostgresSink::new(
            config,
            param.sink_name,
            schema,
            pk_indices,
            param.sink_type.is_append_only(),
        )
    }
}

impl Sink for PostgresSink {
    type LogSinker = PostgresSinkWriter;

    const SINK_NAME: &'static str = POSTGRES_SINK;

    crate::impl_validate_sink_unknown_fields!();

    /// Logs the creation of the sink first (its log function, if any, must accept the call), then
    /// checks the sink; a failed check is logged too.
    async fn validate(&self) -> Result<()> {
        self.log_event(LOG_SEVERITY_INFO, "created", None)
            .await
            .map_err(SinkError::Config)?;
        let result = self.validate_target().await;
        if let Err(e) = &result {
            let error = e.to_report_string();
            if let Err(log_error) = self
                .log_event(LOG_SEVERITY_ERROR, "creation_failed", Some(&error))
                .await
            {
                tracing::warn!(
                    error = %log_error.as_report(),
                    sink = %self.sink_name,
                    "failed to log the failed creation of a postgres sink"
                );
            }
        }
        result
    }

    async fn new_log_sinker(&self, writer_param: SinkWriterParam) -> Result<Self::LogSinker> {
        PostgresSinkWriter::new(
            self.config.clone(),
            self.schema.clone(),
            self.pk_indices.clone(),
            self.is_append_only,
            &writer_param,
        )
        .await
    }
}

pub struct PostgresSinkWriter {
    is_append_only: bool,
    /// Connections are taken from the pool for each chunk. The pool is shared with the other
    /// sinks of the group, if any.
    pool: Arc<PgPool>,
    /// Ordering with the other sinks of the group, if any.
    group: Option<SinkGroupMember>,
    pk_indices: Vec<usize>,
    pk_types: Vec<PgType>,
    schema_types: Vec<PgType>,
    raw_insert_sql: Arc<String>,
    raw_upsert_sql: Arc<String>,
    raw_delete_sql: Arc<String>,
    /// `write_mode = 'batch'`: the statements that write a chunk with one array per column.
    batch: Option<BatchStatements>,
    /// The statement that calls the log function after each committed batch, if any.
    raw_log_sql: Option<Arc<String>>,
    /// The target table, as named in the log.
    log_table: String,
}

impl PostgresSinkWriter {
    async fn new(
        config: PostgresConfig,
        schema: Schema,
        pk_indices: Vec<usize>,
        is_append_only: bool,
        writer_param: &SinkWriterParam,
    ) -> Result<Self> {
        let tcp_keepalive = tcp_keepalive_from_config(&config);

        let pg_conn = config.pg_connection_config();
        let pool = match &config.sink_group {
            Some(group) => PgPool::shared(
                group,
                pg_conn,
                tcp_keepalive,
                config.pool_max_size.unwrap_or(DEFAULT_POOL_MAX_SIZE),
            ),
            None => PgPool::new(pg_conn, tcp_keepalive, 1),
        };
        let group = config.sink_group.as_ref().map(|group| {
            SinkGroupRegistry::global().join(
                group,
                writer_param.sink_id,
                writer_param.actor_id,
                config.is_last_in_group(),
            )
        });

        let pk_indices_lookup = pk_indices.iter().copied().collect::<HashSet<_>>();

        let raw_insert_sql = create_insert_sql(&schema, &config.schema, &config.table);
        let raw_upsert_sql = create_upsert_sql(
            &schema,
            &config.schema,
            &config.table,
            &pk_indices,
            &pk_indices_lookup,
        );
        let raw_delete_sql = create_delete_sql(&schema, &config.schema, &config.table, &pk_indices);
        let raw_log_sql = config
            .quoted_log_function()?
            .map(|name| Arc::new(log_statement(&name)));
        let log_table = format!("{}.{}", config.schema, config.table);

        // Check the target table and the statements once, to fail early. This runs on a
        // connection of the pool: creating a sink opens no other connection.
        let (schema_types, batch) = {
            let mut client = pool.acquire().await?;
            ensure_no_foreign_key_with_client(&client, &config.schema, &config.table).await?;
            if !is_append_only {
                ensure_primary_key_with_client(&client, &config.schema, &config.table).await?;
            }
            let insert_sql = client.prepare_cached(&raw_insert_sql).await?;
            client.prepare_cached(&raw_upsert_sql).await?;
            client.prepare_cached(&raw_delete_sql).await?;
            // The parameters of the insert statement are the columns of the sink, in order:
            // Postgres gives their types, with no schema discovery query.
            let schema_types = insert_sql.params().iter().map(encoding_type).collect_vec();
            if schema_types.len() != schema.fields.len() {
                return Err(SinkError::Postgres(anyhow!(
                    "the insert statement has {} parameters, but the sink has {} columns",
                    schema_types.len(),
                    schema.fields.len()
                )));
            }
            let batch = match config.write_mode {
                PostgresWriteMode::Row => None,
                PostgresWriteMode::Batch => {
                    let batch = BatchStatements::new(&schema, &config, &pk_indices, &schema_types)?;
                    if is_append_only {
                        client.prepare_cached(&batch.insert).await?;
                    } else {
                        client.prepare_cached(&batch.delete).await?;
                        client.prepare_cached(&batch.upsert).await?;
                    }
                    Some(batch)
                }
            };
            (schema_types, batch)
        };
        let pk_types = pk_indices
            .iter()
            .map(|i| schema_types[*i].clone())
            .collect_vec();

        let writer = Self {
            is_append_only,
            pool,
            group,
            pk_indices,
            pk_types,
            schema_types,
            raw_insert_sql: Arc::new(raw_insert_sql),
            raw_upsert_sql: Arc::new(raw_upsert_sql),
            raw_delete_sql: Arc::new(raw_delete_sql),
            batch,
            raw_log_sql,
            log_table,
        };
        Ok(writer)
    }

    /// Writes a chunk in one transaction. After a connection failure, the chunk is written again
    /// on another connection: the transaction of the failed attempt is rolled back by Postgres,
    /// unless the failure happened while committing, in which case the chunk may be written twice
    /// (the sink is at-least-once).
    async fn write_batch(&mut self, chunk: StreamChunk) -> Result<()> {
        let log_content = self.raw_log_sql.as_ref().and_then(|_| {
            BatchCounts::of_chunk(&chunk, self.is_append_only, &self.pk_indices)
                .log_content(&self.log_table)
        });
        let mut attempt = 0;
        loop {
            let (result, connection_failed) = match self.pool.acquire().await {
                Ok(mut client) => {
                    // https://www.postgresql.org/docs/current/limits.html
                    // We have a limit of 65,535 parameters in a single query, as restricted by the PostgreSQL protocol.
                    let result = match (&self.batch, self.is_append_only) {
                        (None, true) => self.write_batch_append_only(&mut client, &chunk).await,
                        (None, false) => {
                            self.write_batch_non_append_only(&mut client, &chunk).await
                        }
                        (Some(batch), true) => {
                            self.write_arrays_append_only(&mut client, batch, &chunk)
                                .await
                        }
                        (Some(batch), false) => {
                            self.write_arrays_non_append_only(&mut client, batch, &chunk)
                                .await
                        }
                    };
                    match result {
                        Ok(()) => {
                            if let (Some(sql), Some(content)) = (&self.raw_log_sql, &log_content) {
                                self.call_log_function(&mut client, sql, content).await;
                            }
                            (Ok(()), false)
                        }
                        Err(e) => {
                            let connection_failed = client.is_closed() || is_connection_error(&e);
                            // The state of the connection is unknown: do not reuse it.
                            client.discard();
                            (Err(SinkError::Postgres(e)), connection_failed)
                        }
                    }
                }
                Err(e) => (Err(SinkError::Postgres(e)), true),
            };
            match result {
                Err(e) if connection_failed && attempt < MAX_RECONNECT_RETRIES => {
                    let backoff = RECONNECT_BASE_BACKOFF * 2u32.pow(attempt);
                    attempt += 1;
                    tracing::warn!(
                        error = %e.as_report(),
                        attempt,
                        ?backoff,
                        "postgres sink connection failed, retrying"
                    );
                    tokio::time::sleep(backoff).await;
                }
                result => return result,
            }
        }
    }

    /// Calls the log function after the commit of a batch, outside its transaction. A failure is
    /// only reported: the batch is committed, and writing it again would duplicate the log.
    async fn call_log_function(&self, client: &mut PgPooledClient, sql: &str, content: &str) {
        let result = async {
            let statement = client.prepare_cached(sql).await?;
            client
                .execute(&statement, &[&LOG_SEVERITY_INFO, &content])
                .await?;
            anyhow::Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(
                error = %e.as_report(),
                table = %self.log_table,
                "failed to call the log function of the postgres sink"
            );
            // A broken connection is dropped by the pool the next time it is taken.
        }
    }

    async fn write_batch_append_only(
        &self,
        client: &mut PgPooledClient,
        chunk: &StreamChunk,
    ) -> anyhow::Result<()> {
        let insert_sql = client.prepare_cached(&self.raw_insert_sql).await?;
        let transaction = Arc::new(client.transaction().await?);
        let mut insert_futures = FuturesUnordered::new();
        for (op, row) in chunk.rows() {
            match op {
                Op::Insert => {
                    let pg_row = convert_row_to_pg_row(row, &self.schema_types);
                    let insert_sql = insert_sql.clone();
                    let raw_insert_sql = self.raw_insert_sql.clone();
                    let transaction = transaction.clone();
                    let future = async move {
                        transaction
                            .execute_raw(&insert_sql, &pg_row)
                            .await
                            .with_context(|| {
                                format!(
                                    "failed to execute insert statement: {}, parameters: {:?}",
                                    raw_insert_sql, pg_row
                                )
                            })
                    };
                    insert_futures.push(future);
                }
                _ => {
                    tracing::error!(
                        "row ignored: an append-only sink should not receive update-insert, update-delete, or delete operations"
                    );
                }
            }
        }

        while let Some(result) = insert_futures.next().await {
            result?;
        }
        drop(insert_futures);
        if let Some(transaction) = Arc::into_inner(transaction) {
            transaction.commit().await?;
        } else {
            tracing::error!("transaction handle was lost");
        }

        Ok(())
    }

    async fn write_batch_non_append_only(
        &self,
        client: &mut PgPooledClient,
        chunk: &StreamChunk,
    ) -> anyhow::Result<()> {
        let delete_sql = client.prepare_cached(&self.raw_delete_sql).await?;
        let upsert_sql = client.prepare_cached(&self.raw_upsert_sql).await?;
        let transaction = Arc::new(client.transaction().await?);
        let mut delete_futures = FuturesUnordered::new();
        let mut upsert_futures = FuturesUnordered::new();
        // Only the last operation of the chunk on each key is sent: no `DELETE` of a key that is
        // written again in the same batch, and no two statements on the same row.
        let (deletes, upserts) = upsert_writes(chunk, &self.pk_indices);
        for row in deletes {
            let pg_row = convert_row_to_pg_row(row.project(&self.pk_indices), &self.pk_types);
            let delete_sql = delete_sql.clone();
            let raw_delete_sql = self.raw_delete_sql.clone();
            let transaction = transaction.clone();
            let future = async move {
                transaction
                    .execute_raw(&delete_sql, &pg_row)
                    .await
                    .with_context(|| {
                        format!(
                            "failed to execute delete statement: {}, parameters: {:?}",
                            raw_delete_sql, pg_row
                        )
                    })
            };
            delete_futures.push(future);
        }
        for row in upserts {
            let pg_row = convert_row_to_pg_row(row, &self.schema_types);
            let upsert_sql = upsert_sql.clone();
            let raw_upsert_sql = self.raw_upsert_sql.clone();
            let transaction = transaction.clone();
            let future = async move {
                transaction
                    .execute_raw(&upsert_sql, &pg_row)
                    .await
                    .with_context(|| {
                        format!(
                            "failed to execute upsert statement: {}, parameters: {:?}",
                            raw_upsert_sql, pg_row
                        )
                    })
            };
            upsert_futures.push(future);
        }
        while let Some(result) = delete_futures.next().await {
            result?;
        }
        while let Some(result) = upsert_futures.next().await {
            result?;
        }
        drop(delete_futures);
        drop(upsert_futures);
        if let Some(transaction) = Arc::into_inner(transaction) {
            transaction.commit().await?;
        } else {
            tracing::error!("transaction handle was lost");
        }
        Ok(())
    }
}

impl PostgresSinkWriter {
    /// `write_mode = 'batch'`: writes the inserts of a chunk with one statement, the values of
    /// each column in one array.
    async fn write_arrays_append_only(
        &self,
        client: &mut PgPooledClient,
        batch: &BatchStatements,
        chunk: &StreamChunk,
    ) -> anyhow::Result<()> {
        let mut rows = vec![];
        for (op, row) in chunk.rows() {
            match op {
                Op::Insert => rows.push(row),
                _ => {
                    tracing::error!(
                        "row ignored: an append-only sink should not receive update-insert, update-delete, or delete operations"
                    );
                }
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        let insert_sql = client.prepare_cached(&batch.insert).await?;
        let columns = rows_to_columns(rows, &self.schema_types);
        let transaction = client.transaction().await?;
        execute_with_arrays(&transaction, &insert_sql, &batch.insert, &columns).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// `write_mode = 'batch'`: writes the last operation of each key of a chunk (see
    /// [`upsert_writes`]) with one delete statement, then one upsert statement, in one
    /// transaction, the values of each column in one array.
    async fn write_arrays_non_append_only(
        &self,
        client: &mut PgPooledClient,
        batch: &BatchStatements,
        chunk: &StreamChunk,
    ) -> anyhow::Result<()> {
        let (deletes, upserts) = upsert_writes(chunk, &self.pk_indices);
        if deletes.is_empty() && upserts.is_empty() {
            return Ok(());
        }
        let delete_sql = client.prepare_cached(&batch.delete).await?;
        let upsert_sql = client.prepare_cached(&batch.upsert).await?;
        let delete_columns = rows_to_columns(
            deletes.into_iter().map(|row| row.project(&self.pk_indices)),
            &self.pk_types,
        );
        let upsert_columns = rows_to_columns(upserts, &self.schema_types);
        let transaction = client.transaction().await?;
        if delete_columns
            .first()
            .is_some_and(|column| !column.is_empty())
        {
            execute_with_arrays(&transaction, &delete_sql, &batch.delete, &delete_columns).await?;
        }
        if upsert_columns
            .first()
            .is_some_and(|column| !column.is_empty())
        {
            execute_with_arrays(&transaction, &upsert_sql, &batch.upsert, &upsert_columns).await?;
        }
        transaction.commit().await?;
        Ok(())
    }
}

/// `write_mode = 'batch'`: the values of the rows, one vector per column, each value converted as
/// in the row statements (see [`convert_row_to_pg_row`]); a `NULL` stays a `NULL` element.
fn rows_to_columns<R: Row>(rows: impl IntoIterator<Item = R>, types: &[PgType]) -> Vec<PgRow> {
    let mut columns: Vec<PgRow> = (0..types.len()).map(|_| vec![]).collect();
    for row in rows {
        for (column, datum) in columns
            .iter_mut()
            .zip_eq_fast(convert_row_to_pg_row(row, types))
        {
            column.push(datum);
        }
    }
    columns
}

/// Executes a batch statement with one array parameter per column.
async fn execute_with_arrays(
    transaction: &tokio_postgres::Transaction<'_>,
    statement: &tokio_postgres::Statement,
    raw_sql: &str,
    columns: &[PgRow],
) -> anyhow::Result<u64> {
    let parameters = columns
        .iter()
        .map(|column| column as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect_vec();
    transaction
        .execute(statement, &parameters)
        .await
        .with_context(|| {
            format!(
                "failed to execute batch statement: {raw_sql}, rows: {}",
                columns.first().map_or(0, |column| column.len())
            )
        })
}

#[async_trait]
impl LogSinker for PostgresSinkWriter {
    async fn consume_log_and_sink(mut self, mut log_reader: impl SinkLogReader) -> Result<!> {
        log_reader.start_from(None).await?;
        loop {
            let (epoch, item) = log_reader.next_item().await?;
            match item {
                LogStoreReadItem::StreamChunk { chunk, chunk_id } => {
                    if let Some(group) = &self.group {
                        // All the earlier epochs of this sink are committed. A `last` sink then
                        // waits for the other sinks of the group to commit this epoch.
                        group.start_epoch(epoch);
                        group.wait_others_finished(epoch).await;
                    }
                    self.write_batch(chunk).await?;
                    log_reader.truncate(TruncateOffset::Chunk { epoch, chunk_id })?;
                }
                LogStoreReadItem::Barrier { .. } => {
                    if let Some(group) = &self.group {
                        // Chunks are committed as they are read: the epoch is committed. This
                        // only updates memory, so a sink without data costs nothing here.
                        group.finish_epoch(epoch);
                    }
                    log_reader.truncate(TruncateOffset::Barrier { epoch })?;
                }
            }
        }
    }
}

/// Whether the error comes from the connection (closed, or terminated by the server) rather than
/// from the statement.
fn is_connection_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .any(|pg_error| {
            pg_error.is_closed()
                || pg_error.code().is_some_and(|state| {
                    // Class 08: connection exception. Class 57P: operator intervention
                    // (admin shutdown, crash shutdown, cannot connect now).
                    state.code().starts_with("08") || state.code().starts_with("57P")
                })
        })
}

fn create_insert_sql(schema: &Schema, schema_name: &str, table_name: &str) -> String {
    let normalized_table_name = format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    );
    let number_of_columns = schema.len();
    let columns: String = schema
        .fields()
        .iter()
        .map(|field| quote_identifier(&field.name))
        .join(", ");
    let column_parameters: String = (0..number_of_columns)
        .map(|i| format!("${}", i + 1))
        .join(", ");
    format!("INSERT INTO {normalized_table_name} ({columns}) VALUES ({column_parameters})")
}

fn create_delete_sql(
    schema: &Schema,
    schema_name: &str,
    table_name: &str,
    pk_indices: &[usize],
) -> String {
    let normalized_table_name = format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    );
    let pk_indices = if pk_indices.is_empty() {
        (0..schema.len()).collect_vec()
    } else {
        pk_indices.to_vec()
    };
    let pk = {
        let pk_symbols = pk_indices
            .iter()
            .map(|pk_index| quote_identifier(&schema.fields()[*pk_index].name))
            .join(", ");
        format!("({})", pk_symbols)
    };
    let parameters: String = (0..pk_indices.len())
        .map(|i| format!("${}", i + 1))
        .join(", ");
    format!("DELETE FROM {normalized_table_name} WHERE {pk} in (({parameters}))")
}

fn create_upsert_sql(
    schema: &Schema,
    schema_name: &str,
    table_name: &str,
    pk_indices: &[usize],
    pk_indices_lookup: &HashSet<usize>,
) -> String {
    let insert_sql = create_insert_sql(schema, schema_name, table_name);
    match on_conflict_clause(schema, pk_indices, pk_indices_lookup) {
        Some(on_conflict) => format!("{insert_sql} {on_conflict}"),
        None => insert_sql,
    }
}

/// The `on conflict` clause of the upsert statements, or `None` without primary key.
fn on_conflict_clause(
    schema: &Schema,
    pk_indices: &[usize],
    pk_indices_lookup: &HashSet<usize>,
) -> Option<String> {
    if pk_indices.is_empty() {
        return None;
    }
    let pk_columns = pk_indices
        .iter()
        .map(|pk_index| quote_identifier(&schema.fields()[*pk_index].name))
        .collect_vec()
        .join(", ");
    let update_parameters: String = (0..schema.len())
        .filter(|i| !pk_indices_lookup.contains(i))
        .map(|i| {
            let column = quote_identifier(&schema.fields()[i].name);
            format!("{column} = EXCLUDED.{column}")
        })
        .collect_vec()
        .join(", ");
    Some(if update_parameters.is_empty() {
        format!("on conflict ({pk_columns}) do nothing")
    } else {
        format!("on conflict ({pk_columns}) do update set {update_parameters}")
    })
}

/// `write_mode = 'batch'`: the cast of the array parameter of a column whose values are encoded
/// as `ty` (see [`encoding_type`]), e.g. `"pg_catalog"."int4"[]`. Only for the types whose values
/// are single scalars: base types and enums (and domains over them, through their base type). An
/// array column can not be sent as an array of its values: `unnest` would expand the nested arrays
/// too.
fn batch_array_cast(column: &str, ty: &PgType) -> Result<String> {
    match ty.kind() {
        PgKind::Simple | PgKind::Enum(_) => Ok(format!(
            "{}.{}[]",
            quote_identifier(ty.schema()),
            quote_identifier(ty.name())
        )),
        _ => Err(SinkError::Config(anyhow!(
            "`{WRITE_MODE_OPTION} = 'batch'` can not send column `{column}` of Postgres type `{}` \
             as an array of values; use `{WRITE_MODE_OPTION} = 'row'` for this sink",
            ty.name()
        ))),
    }
}

/// `unnest($1::<cast 1>, $2::<cast 2>, ...)`.
fn unnest_of_parameters(casts: &[String]) -> String {
    let parameters = casts
        .iter()
        .enumerate()
        .map(|(i, cast)| format!("${}::{cast}", i + 1))
        .join(", ");
    format!("unnest({parameters})")
}

/// `write_mode = 'batch'`: inserts the rows of a chunk, given as one array per column of the sink
/// (`casts`, in the order of the columns).
fn create_batch_insert_sql(
    schema: &Schema,
    schema_name: &str,
    table_name: &str,
    casts: &[String],
) -> String {
    let normalized_table_name = format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    );
    let columns: String = schema
        .fields()
        .iter()
        .map(|field| quote_identifier(&field.name))
        .join(", ");
    format!(
        "INSERT INTO {normalized_table_name} ({columns}) SELECT * FROM {}",
        unnest_of_parameters(casts)
    )
}

/// `write_mode = 'batch'`: upserts the rows of a chunk, with the conflict handling of the row
/// statement (see [`create_upsert_sql`]). The rows of one statement have distinct keys
/// ([`upsert_writes`]), as `on conflict do update` requires.
fn create_batch_upsert_sql(
    schema: &Schema,
    schema_name: &str,
    table_name: &str,
    pk_indices: &[usize],
    pk_indices_lookup: &HashSet<usize>,
    casts: &[String],
) -> String {
    let insert_sql = create_batch_insert_sql(schema, schema_name, table_name, casts);
    match on_conflict_clause(schema, pk_indices, pk_indices_lookup) {
        Some(on_conflict) => format!("{insert_sql} {on_conflict}"),
        None => insert_sql,
    }
}

/// `write_mode = 'batch'`: deletes the rows of a chunk by key, given as one array per key column
/// (`pk_casts`, in the order of `pk_indices`); all the columns without primary key, as the row
/// statement (see [`create_delete_sql`]).
fn create_batch_delete_sql(
    schema: &Schema,
    schema_name: &str,
    table_name: &str,
    pk_indices: &[usize],
    pk_casts: &[String],
) -> String {
    let normalized_table_name = format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    );
    let pk_indices = if pk_indices.is_empty() {
        (0..schema.len()).collect_vec()
    } else {
        pk_indices.to_vec()
    };
    let pk_columns = pk_indices
        .iter()
        .map(|pk_index| quote_identifier(&schema.fields()[*pk_index].name))
        .collect_vec();
    if let [column] = &pk_columns[..] {
        return format!(
            "DELETE FROM {normalized_table_name} WHERE {column} = ANY($1::{})",
            pk_casts[0]
        );
    }
    let condition = pk_columns
        .iter()
        .map(|column| format!("\"__rw_target\".{column} = \"__rw_keys\".{column}"))
        .join(" AND ");
    format!(
        "DELETE FROM {normalized_table_name} AS \"__rw_target\" USING {} AS \"__rw_keys\"({}) WHERE {condition}",
        unnest_of_parameters(pk_casts),
        pk_columns.join(", ")
    )
}

/// `write_mode = 'batch'`: the statements of a sink, built from the types of the parameters of its
/// row insert statement (the encoding types of its columns, see [`encoding_type`]).
#[derive(Debug, Clone)]
struct BatchStatements {
    insert: Arc<String>,
    upsert: Arc<String>,
    delete: Arc<String>,
}

impl BatchStatements {
    fn new(
        schema: &Schema,
        config: &PostgresConfig,
        pk_indices: &[usize],
        schema_types: &[PgType],
    ) -> Result<Self> {
        let casts: Vec<String> = schema
            .fields()
            .iter()
            .zip_eq_fast(schema_types)
            .map(|(field, ty)| batch_array_cast(&field.name, ty))
            .try_collect()?;
        let delete_indices = if pk_indices.is_empty() {
            (0..schema.len()).collect_vec()
        } else {
            pk_indices.to_vec()
        };
        let pk_casts = delete_indices
            .iter()
            .map(|i| casts[*i].clone())
            .collect_vec();
        let pk_indices_lookup = pk_indices.iter().copied().collect::<HashSet<_>>();
        Ok(Self {
            insert: Arc::new(create_batch_insert_sql(
                schema,
                &config.schema,
                &config.table,
                &casts,
            )),
            upsert: Arc::new(create_batch_upsert_sql(
                schema,
                &config.schema,
                &config.table,
                pk_indices,
                &pk_indices_lookup,
                &casts,
            )),
            delete: Arc::new(create_batch_delete_sql(
                schema,
                &config.schema,
                &config.table,
                pk_indices,
                &pk_casts,
            )),
        })
    }
}

/// Quote an identifier for PostgreSQL.
fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace("\"", "\"\""))
}

type PgDatum = Option<ScalarAdapter>;
type PgRow = Vec<PgDatum>;

fn convert_row_to_pg_row(row: impl Row, schema_types: &[PgType]) -> PgRow {
    let mut buffer = Vec::with_capacity(row.len());
    for (i, datum_ref) in row.iter().enumerate() {
        let pg_datum = datum_ref.map(|s| {
            match ScalarAdapter::from_scalar(s, &schema_types[i]) {
                Ok(scalar) => Some(scalar),
                Err(e) => {
                    tracing::error!(error=%e.as_report(), scalar=?s, "Failed to convert scalar to pg value");
                    None
                }
            }
        });
        buffer.push(pg_datum.flatten());
    }
    buffer
}

#[cfg(test)]
mod tests {
    use std::fmt::Display;

    use expect_test::{Expect, expect};
    use risingwave_common::catalog::Field;
    use risingwave_common::types::DataType;

    use super::*;

    fn check(actual: impl Display, expect: Expect) {
        let actual = actual.to_string();
        expect.assert_eq(&actual);
    }

    #[test]
    fn test_create_insert_sql() {
        let schema = Schema::new(vec![
            Field {
                data_type: DataType::Int32,
                name: "a".to_owned(),
            },
            Field {
                data_type: DataType::Int32,
                name: "b".to_owned(),
            },
        ]);
        let schema_name = "test_schema";
        let table_name = "test_table";
        let sql = create_insert_sql(&schema, schema_name, table_name);
        check(
            sql,
            expect![[r#"INSERT INTO "test_schema"."test_table" ("a", "b") VALUES ($1, $2)"#]],
        );
    }

    #[test]
    fn test_create_delete_sql() {
        let schema = Schema::new(vec![
            Field {
                data_type: DataType::Int32,
                name: "a".to_owned(),
            },
            Field {
                data_type: DataType::Int32,
                name: "b".to_owned(),
            },
        ]);
        let schema_name = "test_schema";
        let table_name = "test_table";
        let sql = create_delete_sql(&schema, schema_name, table_name, &[1]);
        check(
            sql,
            expect![[r#"DELETE FROM "test_schema"."test_table" WHERE ("b") in (($1))"#]],
        );
        let table_name = "test_table";
        let sql = create_delete_sql(&schema, schema_name, table_name, &[0, 1]);
        check(
            sql,
            expect![[r#"DELETE FROM "test_schema"."test_table" WHERE ("a", "b") in (($1, $2))"#]],
        );
    }

    #[test]
    fn test_create_upsert_sql() {
        let schema = Schema::new(vec![
            Field {
                data_type: DataType::Int32,
                name: "a".to_owned(),
            },
            Field {
                data_type: DataType::Int32,
                name: "b".to_owned(),
            },
        ]);
        let schema_name = "test_schema";
        let table_name = "test_table";
        let pk_indices_lookup = HashSet::from_iter([1]);
        let sql = create_upsert_sql(&schema, schema_name, table_name, &[1], &pk_indices_lookup);
        check(
            sql,
            expect![[
                r#"INSERT INTO "test_schema"."test_table" ("a", "b") VALUES ($1, $2) on conflict ("b") do update set "a" = EXCLUDED."a""#
            ]],
        );
    }

    #[test]
    fn test_create_upsert_sql_all_columns_are_primary_keys() {
        let schema = Schema::new(vec![
            Field {
                data_type: DataType::Int32,
                name: "user_id".to_owned(),
            },
            Field {
                data_type: DataType::Int32,
                name: "client_id".to_owned(),
            },
        ]);
        let schema_name = "test_schema";
        let table_name = "test_table";
        let pk_indices_lookup = HashSet::from_iter([0, 1]);
        let sql = create_upsert_sql(
            &schema,
            schema_name,
            table_name,
            &[0, 1],
            &pk_indices_lookup,
        );
        check(
            sql,
            expect![[
                r#"INSERT INTO "test_schema"."test_table" ("user_id", "client_id") VALUES ($1, $2) on conflict ("user_id", "client_id") do nothing"#
            ]],
        );
    }

    fn two_int_columns(a: &str, b: &str) -> Schema {
        Schema::new(vec![
            Field {
                data_type: DataType::Int32,
                name: a.to_owned(),
            },
            Field {
                data_type: DataType::Varchar,
                name: b.to_owned(),
            },
        ])
    }

    #[test]
    fn test_batch_array_cast() {
        check(
            batch_array_cast("a", &PgType::INT4).unwrap(),
            expect![[r#""pg_catalog"."int4"[]"#]],
        );
        check(
            batch_array_cast("a", &PgType::TIMESTAMPTZ).unwrap(),
            expect![[r#""pg_catalog"."timestamptz"[]"#]],
        );
        let error = batch_array_cast("tags", &PgType::TEXT_ARRAY).unwrap_err();
        check(
            error.to_report_string(),
            expect![
                "config error: `write_mode = 'batch'` can not send column `tags` of Postgres type `_text` as an array of values; use `write_mode = 'row'` for this sink"
            ],
        );
    }

    #[test]
    fn test_create_batch_sql() {
        let schema = two_int_columns("a", "b");
        let casts = vec![
            batch_array_cast("a", &PgType::INT4).unwrap(),
            batch_array_cast("b", &PgType::VARCHAR).unwrap(),
        ];
        check(
            create_batch_insert_sql(&schema, "s", "t", &casts),
            expect![[
                r#"INSERT INTO "s"."t" ("a", "b") SELECT * FROM unnest($1::"pg_catalog"."int4"[], $2::"pg_catalog"."varchar"[])"#
            ]],
        );
        check(
            create_batch_upsert_sql(&schema, "s", "t", &[0], &HashSet::from_iter([0]), &casts),
            expect![[
                r#"INSERT INTO "s"."t" ("a", "b") SELECT * FROM unnest($1::"pg_catalog"."int4"[], $2::"pg_catalog"."varchar"[]) on conflict ("a") do update set "b" = EXCLUDED."b""#
            ]],
        );
        // Every column in the primary key: the same `do nothing` as the row statement.
        check(
            create_batch_upsert_sql(
                &schema,
                "s",
                "t",
                &[0, 1],
                &HashSet::from_iter([0, 1]),
                &casts,
            ),
            expect![[
                r#"INSERT INTO "s"."t" ("a", "b") SELECT * FROM unnest($1::"pg_catalog"."int4"[], $2::"pg_catalog"."varchar"[]) on conflict ("a", "b") do nothing"#
            ]],
        );
        check(
            create_batch_delete_sql(&schema, "s", "t", &[0], &casts[..1]),
            expect![[r#"DELETE FROM "s"."t" WHERE "a" = ANY($1::"pg_catalog"."int4"[])"#]],
        );
        check(
            create_batch_delete_sql(
                &schema,
                "s",
                "t",
                &[1, 0],
                &[casts[1].clone(), casts[0].clone()],
            ),
            expect![[
                r#"DELETE FROM "s"."t" AS "__rw_target" USING unnest($1::"pg_catalog"."varchar"[], $2::"pg_catalog"."int4"[]) AS "__rw_keys"("b", "a") WHERE "__rw_target"."b" = "__rw_keys"."b" AND "__rw_target"."a" = "__rw_keys"."a""#
            ]],
        );
    }

    #[test]
    fn test_write_mode_option() {
        assert_eq!(PostgresWriteMode::default(), PostgresWriteMode::Row);
        assert_eq!(
            PostgresWriteMode::parse("batch").unwrap(),
            PostgresWriteMode::Batch
        );
        assert!(PostgresWriteMode::parse("rows").is_err());
        let properties = |mode: Option<&str>| {
            let mut properties = BTreeMap::from([
                ("host".to_owned(), "localhost".to_owned()),
                ("port".to_owned(), "5432".to_owned()),
                ("user".to_owned(), "u".to_owned()),
                ("password".to_owned(), String::new()),
                ("database".to_owned(), "d".to_owned()),
                ("table".to_owned(), "t".to_owned()),
                ("type".to_owned(), "upsert".to_owned()),
            ]);
            if let Some(mode) = mode {
                properties.insert(WRITE_MODE_OPTION.to_owned(), mode.to_owned());
            }
            properties
        };
        assert_eq!(
            PostgresConfig::from_btreemap(properties(None))
                .unwrap()
                .write_mode,
            PostgresWriteMode::Row
        );
        assert_eq!(
            PostgresConfig::from_btreemap(properties(Some("batch")))
                .unwrap()
                .write_mode,
            PostgresWriteMode::Batch
        );
        assert!(PostgresConfig::from_btreemap(properties(Some("bulk"))).is_err());
    }

    mod live {
        //! Tests against a Postgres server, ignored by default. They need `PGHOST`, `PGPORT` and
        //! `PGUSER` (a superuser with trust authentication):
        //! `cargo test -p risingwave_connector --lib sink::postgres::tests::live -- --ignored`

        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

        use risingwave_common::catalog::Field;
        use risingwave_common::test_prelude::StreamChunkTestExt;
        use risingwave_common::types::DataType;

        use super::super::*;
        use crate::sink::catalog::SinkId;

        const TEST_DATABASE: &str = "rw_postgres_sink_live_test";

        fn connection_config(database: &str) -> PgConnectionConfig {
            PgConnectionConfig {
                host: std::env::var("PGHOST").unwrap_or_else(|_| "localhost".to_owned()),
                port: std::env::var("PGPORT")
                    .ok()
                    .and_then(|port| port.parse().ok())
                    .unwrap_or(5432),
                user: std::env::var("PGUSER").unwrap_or_else(|_| "postgres".to_owned()),
                password: String::new(),
                database: database.to_owned(),
                ssl_mode: SslMode::Disabled,
                ssl_root_cert: None,
            }
        }

        fn sink_config(table: &str, sink_type: &str, group: Option<&str>) -> PostgresConfig {
            let conn = connection_config(TEST_DATABASE);
            let mut properties = BTreeMap::from([
                ("host".to_owned(), conn.host),
                ("port".to_owned(), conn.port.to_string()),
                ("user".to_owned(), conn.user),
                ("password".to_owned(), conn.password),
                ("database".to_owned(), conn.database),
                ("schema".to_owned(), "s".to_owned()),
                ("table".to_owned(), table.to_owned()),
                ("type".to_owned(), sink_type.to_owned()),
            ]);
            if let Some(group) = group {
                properties.insert("sink_group".to_owned(), group.to_owned());
                properties.insert("pool.max_size".to_owned(), "2".to_owned());
            }
            PostgresConfig::from_btreemap(properties).unwrap()
        }

        fn fields(fields: &[(&str, DataType)]) -> Schema {
            Schema::new(
                fields
                    .iter()
                    .map(|(name, data_type)| Field {
                        data_type: data_type.clone(),
                        name: (*name).to_owned(),
                    })
                    .collect(),
            )
        }

        fn writer_param(id: u32) -> SinkWriterParam {
            let mut param = SinkWriterParam::for_test();
            param.sink_id = SinkId::new(id);
            param.actor_id = id.into();
            param
        }

        /// Number of server processes serving the test database.
        async fn backends(admin: &tokio_postgres::Client) -> i64 {
            admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = $1",
                    &[&TEST_DATABASE],
                )
                .await
                .unwrap()
                .get(0)
        }

        /// Waits for the number of server processes of the test database to be `expected`.
        async fn wait_for_backends(admin: &tokio_postgres::Client, expected: i64) -> i64 {
            let mut count = backends(admin).await;
            for _ in 0..100 {
                if count == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                count = backends(admin).await;
            }
            count
        }

        #[tokio::test(flavor = "multi_thread")]
        #[ignore]
        async fn test_writer_uses_only_pool_connections() {
            let admin = create_pg_client(&connection_config("postgres"), None)
                .await
                .unwrap();
            // One statement at a time: these cannot run in a transaction.
            for sql in [
                format!("DROP DATABASE IF EXISTS {TEST_DATABASE} WITH (FORCE)"),
                format!("CREATE DATABASE {TEST_DATABASE}"),
            ] {
                admin.batch_execute(&sql).await.unwrap();
            }
            {
                let setup = create_pg_client(&connection_config(TEST_DATABASE), None)
                    .await
                    .unwrap();
                setup
                    .batch_execute(
                        r#"
                        CREATE SCHEMA s;
                        CREATE TYPE s.mood AS ENUM ('sad', 'happy');
                        CREATE DOMAIN s.label AS text;
                        CREATE TABLE s.t (
                            id int PRIMARY KEY,
                            name varchar,
                            u uuid,
                            n numeric,
                            e s.mood,
                            ts timestamptz
                        );
                        CREATE TABLE s.types (id int PRIMARY KEY, tags text[], moods s.mood[], d s.label);
                        CREATE TABLE s.no_pk (id int, name varchar);
                        CREATE TABLE s.parent (id int PRIMARY KEY);
                        CREATE TABLE s.child (id int PRIMARY KEY, parent_id int REFERENCES s.parent (id));
                        "#,
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(wait_for_backends(&admin, 0).await, 0);

            // The types come from the insert statement, for the columns of the sink only.
            {
                let schema = fields(&[
                    ("d", DataType::Varchar),
                    ("moods", DataType::Varchar.list()),
                    ("tags", DataType::Varchar.list()),
                    ("id", DataType::Int32),
                ]);
                let writer = PostgresSinkWriter::new(
                    sink_config("types", "upsert", None),
                    schema,
                    vec![3],
                    false,
                    &writer_param(100),
                )
                .await
                .unwrap();
                assert_eq!(writer.schema_types[0], PgType::TEXT);
                assert!(matches!(
                    writer.schema_types[1].kind(),
                    PgKind::Array(inner) if matches!(inner.kind(), PgKind::Enum(_))
                ));
                assert_eq!(writer.schema_types[2], PgType::TEXT_ARRAY);
                assert_eq!(writer.schema_types[3], PgType::INT4);
                assert_eq!(writer.pk_types, vec![PgType::INT4]);
                // A sink without a group has a pool of one connection.
                assert_eq!(backends(&admin).await, 1);
            }
            assert_eq!(wait_for_backends(&admin, 0).await, 0);

            // The checks of the target table still fail early.
            let simple = fields(&[("id", DataType::Int32), ("name", DataType::Varchar)]);
            let error = PostgresSinkWriter::new(
                sink_config("no_pk", "upsert", None),
                simple.clone(),
                vec![0],
                false,
                &writer_param(101),
            )
            .await
            .err()
            .unwrap();
            assert!(
                error
                    .to_report_string()
                    .contains("should define the primary key"),
                "{}",
                error.to_report_string()
            );
            PostgresSinkWriter::new(
                sink_config("no_pk", "append-only", None),
                simple.clone(),
                vec![],
                true,
                &writer_param(102),
            )
            .await
            .unwrap();
            let error = PostgresSinkWriter::new(
                sink_config("child", "upsert", None),
                fields(&[("id", DataType::Int32), ("parent_id", DataType::Int32)]),
                vec![0],
                false,
                &writer_param(103),
            )
            .await
            .err()
            .unwrap();
            assert!(
                error.to_report_string().contains("foreign key"),
                "{}",
                error.to_report_string()
            );
            let error = PostgresSinkWriter::new(
                sink_config("t", "upsert", None),
                fields(&[("id", DataType::Int32), ("missing", DataType::Varchar)]),
                vec![0],
                false,
                &writer_param(104),
            )
            .await
            .err()
            .unwrap();
            assert!(
                error.to_report_string().contains("missing"),
                "{}",
                error.to_report_string()
            );
            assert_eq!(wait_for_backends(&admin, 0).await, 0);

            // The sinks of a group are created and write with the connections of the pool only.
            let schema = fields(&[
                ("id", DataType::Int32),
                ("name", DataType::Varchar),
                ("u", DataType::Varchar),
                ("n", DataType::Varchar),
                ("e", DataType::Varchar),
                ("ts", DataType::Timestamptz),
            ]);
            let max_backends = Arc::new(AtomicI64::new(0));
            let stop = Arc::new(AtomicBool::new(false));
            let sampler = {
                let max_backends = max_backends.clone();
                let stop = stop.clone();
                let sampler_client = create_pg_client(&connection_config("postgres"), None)
                    .await
                    .unwrap();
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        max_backends.fetch_max(backends(&sampler_client).await, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
            };
            let mut writers = futures::future::try_join_all((0..8).map(|i| {
                let schema = schema.clone();
                async move {
                    PostgresSinkWriter::new(
                        sink_config("t", "upsert", Some("live-test-group")),
                        schema,
                        vec![0],
                        false,
                        &writer_param(i),
                    )
                    .await
                }
            }))
            .await
            .unwrap();
            assert_eq!(
                writers[0].schema_types[..4],
                [PgType::INT4, PgType::VARCHAR, PgType::UUID, PgType::NUMERIC]
            );
            assert!(matches!(writers[0].schema_types[4].kind(), PgKind::Enum(_)));
            assert_eq!(writers[0].schema_types[5], PgType::TIMESTAMPTZ);

            futures::future::try_join_all(writers.iter_mut().enumerate().map(|(i, writer)| {
                let chunk = StreamChunk::from_pretty(&format!(
                    " i T T T T TZ
                    + {i} a 123e4567-e89b-12d3-a456-426614174000 1.5 sad 2024-01-01T00:00:00Z
                    + {} b 123e4567-e89b-12d3-a456-426614174001 2.5 happy 2024-01-01T00:00:00Z",
                    i + 100
                ));
                async move { writer.write_batch(chunk).await }
            }))
            .await
            .unwrap();
            futures::future::try_join_all(writers.iter_mut().enumerate().map(|(i, writer)| {
                let chunk = StreamChunk::from_pretty(&format!(
                    " i T T T T TZ
                    - {} b 123e4567-e89b-12d3-a456-426614174001 2.5 happy 2024-01-01T00:00:00Z
                    + {i} c 123e4567-e89b-12d3-a456-426614174000 3.5 happy 2024-01-01T00:00:00Z",
                    i + 100
                ));
                async move { writer.write_batch(chunk).await }
            }))
            .await
            .unwrap();

            stop.store(true, Ordering::Relaxed);
            sampler.await.unwrap();
            assert!(
                (1..=2).contains(&max_backends.load(Ordering::Relaxed)),
                "8 sinks of a group with `pool.max_size = 2` used {} connections",
                max_backends.load(Ordering::Relaxed)
            );
            let row = admin_query_one(
                "SELECT count(*), min(name), max(name), sum(n)::text, min(e::text), min(u::text) FROM s.t",
            )
            .await;
            assert_eq!(row.get::<_, i64>(0), 8);
            assert_eq!(row.get::<_, &str>(1), "c");
            assert_eq!(row.get::<_, &str>(2), "c");
            assert_eq!(row.get::<_, &str>(3), "28.0");
            assert_eq!(row.get::<_, &str>(4), "happy");
            assert_eq!(
                row.get::<_, &str>(5),
                "123e4567-e89b-12d3-a456-426614174000"
            );

            // The connections are closed with the last sink of the group.
            drop(writers);
            assert_eq!(wait_for_backends(&admin, 0).await, 0);

            // A statement abandoned by its caller does not leave a connection behind: the
            // connection is closed once the server has finished the statement.
            let pool = PgPool::new(connection_config(TEST_DATABASE), None, 1);
            let abandoned = tokio::time::timeout(Duration::from_millis(300), async {
                let client = pool.acquire().await.unwrap();
                client.batch_execute("SELECT pg_sleep(2)").await.unwrap();
            })
            .await;
            assert!(abandoned.is_err());
            drop(pool);
            assert_eq!(wait_for_backends(&admin, 0).await, 0);

            admin
                .batch_execute(&format!("DROP DATABASE {TEST_DATABASE} WITH (FORCE)"))
                .await
                .unwrap();
        }

        /// `write_mode = 'batch'` writes the same rows as `row`: two sinks with the same rows, one
        /// per mode, into two tables of the same definition (every supported type, `NULL`s, an
        /// enum, a domain, a composite primary key), with inserts, updates and deletes of the same
        /// keys in one chunk; an array column is refused in batch mode.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore]
        async fn test_batch_writes_equal_row_writes() {
            const DATABASE: &str = "rw_postgres_sink_batch_live_test";
            let admin = create_pg_client(&connection_config("postgres"), None)
                .await
                .unwrap();
            for sql in [
                format!("DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)"),
                format!("CREATE DATABASE {DATABASE}"),
            ] {
                admin.batch_execute(&sql).await.unwrap();
            }
            let columns = "k1 int, k2 text, j jsonb, n numeric, ts timestamptz, d date, \
                 b bytea, u uuid, v varchar, t text, f bool, i2 smallint, i8 bigint, r real, \
                 dp double precision, e s.mood, l s.label";
            {
                let setup = create_pg_client(&connection_config(DATABASE), None)
                    .await
                    .unwrap();
                setup
                    .batch_execute(&format!(
                        "CREATE SCHEMA s; \
                         CREATE TYPE s.mood AS ENUM ('sad', 'happy'); \
                         CREATE DOMAIN s.label AS text CHECK (VALUE <> 'forbidden'); \
                         CREATE TABLE s.by_row ({columns}, PRIMARY KEY (k1, k2)); \
                         CREATE TABLE s.by_batch ({columns}, PRIMARY KEY (k1, k2)); \
                         CREATE TABLE s.single_row (k int PRIMARY KEY, v text); \
                         CREATE TABLE s.single_batch (k int PRIMARY KEY, v text); \
                         CREATE TABLE s.append_row (k int, v text); \
                         CREATE TABLE s.append_batch (k int, v text); \
                         CREATE TABLE s.with_array (k int PRIMARY KEY, tags text[]);"
                    ))
                    .await
                    .unwrap();
            }
            let config = |table: &str, sink_type: &str, mode: &str| {
                let conn = connection_config(DATABASE);
                PostgresConfig::from_btreemap(BTreeMap::from([
                    ("host".to_owned(), conn.host),
                    ("port".to_owned(), conn.port.to_string()),
                    ("user".to_owned(), conn.user),
                    ("password".to_owned(), conn.password),
                    ("database".to_owned(), conn.database),
                    ("schema".to_owned(), "s".to_owned()),
                    ("table".to_owned(), table.to_owned()),
                    ("type".to_owned(), sink_type.to_owned()),
                    (WRITE_MODE_OPTION.to_owned(), mode.to_owned()),
                ]))
                .unwrap()
            };
            let types = [
                ("k1", DataType::Int32),
                ("k2", DataType::Varchar),
                ("j", DataType::Jsonb),
                ("n", DataType::Decimal),
                ("ts", DataType::Timestamptz),
                ("d", DataType::Date),
                ("b", DataType::Bytea),
                ("u", DataType::Varchar),
                ("v", DataType::Varchar),
                ("t", DataType::Varchar),
                ("f", DataType::Boolean),
                ("i2", DataType::Int16),
                ("i8", DataType::Int64),
                ("r", DataType::Float32),
                ("dp", DataType::Float64),
                ("e", DataType::Varchar),
                ("l", DataType::Varchar),
            ];
            let schema = fields(&types);
            let data_types = types.iter().map(|(_, ty)| ty.clone()).collect_vec();
            let row = |values: [Option<&str>; 17]| {
                risingwave_common::row::OwnedRow::new(
                    values
                        .iter()
                        .zip_eq_fast(&data_types)
                        .map(|(value, ty)| {
                            value.map(|value| {
                                risingwave_common::types::ScalarImpl::from_text(value, ty).unwrap()
                            })
                        })
                        .collect(),
                )
            };
            let full = |k1: &str, k2: &str, v: &str| {
                row([
                    Some(k1),
                    Some(k2),
                    Some(r#"{"a": [1, null, "x"]}"#),
                    Some("12345678901234567890.123456789"),
                    Some("2024-01-02 03:04:05.678+00:00"),
                    Some("2024-02-29"),
                    Some("\\x00ff10"),
                    Some("123e4567-e89b-12d3-a456-426614174000"),
                    Some(v),
                    Some("text with 'quotes' and , commas"),
                    Some("true"),
                    Some("-32768"),
                    Some("9223372036854775807"),
                    Some("1.5"),
                    Some("-2.25e10"),
                    Some("happy"),
                    Some("a label"),
                ])
            };
            let nulls = |k1: &str, k2: &str| {
                let mut values = [None; 17];
                values[0] = Some(k1);
                values[1] = Some(k2);
                row(values)
            };
            let chunks = [
                StreamChunk::from_rows(
                    &[
                        (Op::Insert, full("1", "a", "first")),
                        (Op::Insert, nulls("2", "b")),
                        (Op::Insert, full("3", "c", "third")),
                        (Op::Insert, full("4", "d", "fourth")),
                    ],
                    &data_types,
                ),
                // In one chunk: an update, a delete, a delete then an insert of the same key, an
                // insert then a delete of a new key, an update to NULL values.
                StreamChunk::from_rows(
                    &[
                        (Op::UpdateDelete, full("1", "a", "first")),
                        (Op::UpdateInsert, full("1", "a", "updated")),
                        (Op::Delete, full("3", "c", "third")),
                        (Op::Delete, full("4", "d", "fourth")),
                        (Op::Insert, full("4", "d", "again")),
                        (Op::Insert, full("5", "e", "short-lived")),
                        (Op::Delete, full("5", "e", "short-lived")),
                        (Op::UpdateDelete, nulls("2", "b")),
                        (Op::UpdateInsert, nulls("2", "b")),
                        (Op::Insert, nulls("6", "f")),
                    ],
                    &data_types,
                ),
            ];
            for (table, mode) in [("by_row", "row"), ("by_batch", "batch")] {
                // The writer prepares the statements of its mode (the check of the sink reads
                // the types of the table, which does not resolve an enum outside `public`).
                let mut writer = PostgresSinkWriter::new(
                    config(table, "upsert", mode),
                    schema.clone(),
                    vec![0, 1],
                    false,
                    &writer_param(200),
                )
                .await
                .unwrap();
                assert_eq!(writer.batch.is_some(), mode == "batch");
                for chunk in &chunks {
                    writer.write_batch(chunk.clone()).await.unwrap();
                }
            }
            let client = create_pg_client(&connection_config(DATABASE), None)
                .await
                .unwrap();
            let rows = |table: &str| {
                format!("SELECT k1, k2, row_to_json(x)::text FROM s.{table} x ORDER BY k1, k2")
            };
            let by_row = client.query(&rows("by_row"), &[]).await.unwrap();
            let by_batch = client.query(&rows("by_batch"), &[]).await.unwrap();
            let texts = |rows: &[tokio_postgres::Row]| {
                rows.iter().map(|row| row.get::<_, String>(2)).collect_vec()
            };
            assert_eq!(by_row.len(), 4);
            assert_eq!(texts(&by_row), texts(&by_batch));
            assert!(texts(&by_batch)[0].contains("updated"));

            // A single-column key and an append-only sink.
            let single = fields(&[("k", DataType::Int32), ("v", DataType::Varchar)]);
            for (suffix, mode) in [("row", "row"), ("batch", "batch")] {
                let mut writer = PostgresSinkWriter::new(
                    config(&format!("single_{suffix}"), "upsert", mode),
                    single.clone(),
                    vec![0],
                    false,
                    &writer_param(201),
                )
                .await
                .unwrap();
                writer
                    .write_batch(StreamChunk::from_pretty(
                        " i T
                        + 1 a
                        + 2 b
                        + 3 .",
                    ))
                    .await
                    .unwrap();
                writer
                    .write_batch(StreamChunk::from_pretty(
                        " i T
                        - 1 a
                        U- 2 b
                        U+ 2 c
                        + 4 d",
                    ))
                    .await
                    .unwrap();
                let mut writer = PostgresSinkWriter::new(
                    config(&format!("append_{suffix}"), "append-only", mode),
                    single.clone(),
                    vec![],
                    true,
                    &writer_param(202),
                )
                .await
                .unwrap();
                writer
                    .write_batch(StreamChunk::from_pretty(
                        " i T
                        + 1 a
                        + 1 a
                        + 2 .",
                    ))
                    .await
                    .unwrap();
            }
            for (a, b) in [
                ("single_row", "single_batch"),
                ("append_row", "append_batch"),
            ] {
                let query = |table: &str| {
                    format!(
                        "SELECT coalesce(string_agg(k || ':' || coalesce(v, 'NULL'), ',' ORDER BY k, v), '') FROM s.{table}"
                    )
                };
                let a = client
                    .query_one(&query(a), &[])
                    .await
                    .unwrap()
                    .get::<_, String>(0);
                let b = client
                    .query_one(&query(b), &[])
                    .await
                    .unwrap()
                    .get::<_, String>(0);
                assert_eq!(a, b);
            }

            // An array column can not be written in batch mode: refused when the sink is checked.
            let with_array = fields(&[("k", DataType::Int32), ("tags", DataType::Varchar.list())]);
            let error = PostgresSink::new(
                config("with_array", "upsert", "batch"),
                "sink_with_array".to_owned(),
                with_array.clone(),
                vec![0],
                false,
            )
            .unwrap()
            .validate_target()
            .await
            .unwrap_err();
            assert!(
                error
                    .to_report_string()
                    .contains("can not send column `tags`"),
                "{}",
                error.to_report_string()
            );
            drop(client);
            admin
                .batch_execute(&format!("DROP DATABASE {DATABASE} WITH (FORCE)"))
                .await
                .unwrap();
        }

        async fn admin_query_one(sql: &str) -> tokio_postgres::Row {
            let client = create_pg_client(&connection_config(TEST_DATABASE), None)
                .await
                .unwrap();
            client.query_one(sql, &[]).await.unwrap()
        }
    }
}
