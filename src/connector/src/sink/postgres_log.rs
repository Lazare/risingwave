// Copyright 2026 RisingWave Labs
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

//! Log function of a Postgres sink.
//!
//! When the option `log_function` is set (usually in the Postgres connection of a sink group),
//! the sink calls, after each committed batch,
//!
//! ```sql
//! SELECT <log_function>('info', '{"table": "<schema>.<table>", "inserts": 120}');
//! ```
//!
//! The first argument is the severity of the log, the second its content: a JSON object with the
//! name of the target table and the number of rows the batch wrote, by kind. A counter that is
//! zero is left out, and a batch whose counters are all zero is not logged:
//!
//! - an append-only sink counts `inserts`;
//! - an upsert sink writes both new and updated rows with `INSERT .. ON CONFLICT DO UPDATE`, so it
//!   cannot tell them apart: it counts `upserts` (inserts and the new version of updated rows)
//!   and `deletes`. Both count the statements sent: for each key of the target table, only the
//!   last operation of the batch on it is sent (see [`upsert_writes`]), so an update is one
//!   upsert and no `DELETE`, whether it reaches the sink as an update pair or as a delete and an
//!   insert of the same key.
//!
//! The function is called after the commit, outside the transaction of the batch: a log function
//! may write its log even when the transaction that called it is rolled back, so a call inside
//! the transaction could log a batch that is then rolled back. A failed call does not fail the
//! sink: it is reported as a warning, and the data of the batch stays committed.
//!
//! The same function logs the events of the group and of its sinks (see [`event_content`]):
//!
//! - `CREATE CONNECTION` (and `ALTER CONNECTION`) calls it once with
//!   `{"event": "initialization", "connection": "<name>"}`: an error of the Postgres server
//!   refuses the connection.
//! - `CREATE SINK` calls it first, before any other check, with
//!   `{"event": "created", "sink": "<name>", "table": "<schema>.<table>"}`: an error refuses the
//!   sink. For a sink without connection, this call is also the test of the function. If a later
//!   check of the sink fails, the sink logs `{"event": "creation_failed", ..., "error": "..."}`
//!   with the severity `error`.
//! - `DROP SINK` (also a sink dropped by a cascade) calls it with `{"event": "dropped", ...}`
//!   before the sink stops. An error there is only a warning: the sink is dropped anyway.

use std::collections::HashMap;

use anyhow::{Context, bail};
use risingwave_common::array::{Op, RowRef, StreamChunk};
use risingwave_common::row::{Row, RowExt};

/// Severity of the log of a committed batch and of the events.
pub const LOG_SEVERITY_INFO: &str = "info";
/// Severity of the log of a failed creation.
pub const LOG_SEVERITY_ERROR: &str = "error";

/// The name of the option that gives the log function.
pub const LOG_FUNCTION_OPTION: &str = "log_function";

/// Parses the name of a log function as it would be written in SQL: `name` or `schema.name`, each
/// part either an unquoted identifier (folded to lower case, like Postgres does) or a quoted
/// identifier (`"Name"`, kept as is, `""` for a quote). Returns the name quoted part by part, to
/// be put in a statement as is.
pub fn parse_log_function_name(name: &str) -> anyhow::Result<String> {
    let mut parts = Vec::new();
    let mut chars = name.trim().chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') if chars.peek() == Some(&'"') => {
                        chars.next();
                        part.push('"');
                    }
                    Some('"') => break,
                    Some(c) => part.push(c),
                    None => bail!("unterminated quoted identifier in `{LOG_FUNCTION_OPTION}`"),
                }
            }
            if part.is_empty() {
                bail!("empty quoted identifier in `{LOG_FUNCTION_OPTION}`");
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                let valid = if part.is_empty() {
                    c.is_ascii_alphabetic() || c == '_'
                } else {
                    c.is_ascii_alphanumeric() || c == '_' || c == '$'
                };
                if !valid {
                    bail!(
                        "invalid character `{c}` in `{LOG_FUNCTION_OPTION}` = `{name}`: expected \
                         `function` or `schema.function`, with double quotes around a name that \
                         is not a plain identifier"
                    );
                }
                part.push(c.to_ascii_lowercase());
                chars.next();
            }
            if part.is_empty() {
                bail!("empty name in `{LOG_FUNCTION_OPTION}` = `{name}`");
            }
        }
        parts.push(part);
        match chars.next() {
            None => break,
            Some('.') => {}
            Some(c) => bail!("unexpected character `{c}` in `{LOG_FUNCTION_OPTION}` = `{name}`"),
        }
    }
    if parts.len() > 2 {
        bail!("`{LOG_FUNCTION_OPTION}` = `{name}` must be `function` or `schema.function`");
    }
    Ok(parts
        .iter()
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("."))
}

/// The statement that calls the log function, given its quoted name.
pub fn log_statement(quoted_name: &str) -> String {
    format!("SELECT {quoted_name}($1::text, $2::text)")
}

/// Calls the log function once, outside any transaction, and returns the error of the Postgres
/// server if any.
pub async fn call_log_function(
    client: &tokio_postgres::Client,
    quoted_name: &str,
    severity: &str,
    content: &str,
) -> anyhow::Result<()> {
    client
        .execute(&log_statement(quoted_name), &[&severity, &content])
        .await
        .with_context(|| {
            format!(
                "the log function {quoted_name} (option `{LOG_FUNCTION_OPTION}`) failed for \
                 {content}"
            )
        })?;
    Ok(())
}

/// The content of the log of an event: a JSON object `{"event": "<event>", <fields>}`, with the
/// fields in the given order.
pub fn event_content(event: &str, fields: &[(&str, &str)]) -> String {
    let mut content = format!("{{\"event\": {}", json_string(event));
    for (name, value) in fields {
        content.push_str(&format!(", {}: {}", json_string(name), json_string(value)));
    }
    content.push('}');
    content
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("a string is always serializable")
}

/// Number of rows of each kind that a batch writes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BatchCounts {
    pub inserts: usize,
    pub upserts: usize,
    pub deletes: usize,
}

/// The statements that an upsert sink sends for `chunk`: for each key of the target table
/// (`pk_indices`), only the last operation of the chunk on that key. It is a delete if that last
/// operation removes the row, an upsert if it writes it, so an update that reaches the sink as a
/// delete and an insert of the same key is one upsert and no `DELETE`. Each key appears at most
/// once in the result, so the statements of a batch never touch the same row twice.
pub fn upsert_writes<'a>(
    chunk: &'a StreamChunk,
    pk_indices: &[usize],
) -> (Vec<RowRef<'a>>, Vec<RowRef<'a>>) {
    let rows = chunk.rows().collect::<Vec<_>>();
    let mut last_of_key = HashMap::with_capacity(rows.len());
    for (i, (_, row)) in rows.iter().enumerate() {
        last_of_key.insert(row.project(pk_indices).to_owned_row(), i);
    }
    let mut deletes = vec![];
    let mut upserts = vec![];
    for (i, (op, row)) in rows.into_iter().enumerate() {
        if last_of_key[&row.project(pk_indices).to_owned_row()] != i {
            continue;
        }
        match op {
            Op::Delete | Op::UpdateDelete => deletes.push(row),
            Op::Insert | Op::UpdateInsert => upserts.push(row),
        }
    }
    (deletes, upserts)
}

impl BatchCounts {
    /// Counts the statements that the sink sends for `chunk` (see the documentation of the
    /// module and [`upsert_writes`]). `pk_indices` is the primary key of the target table.
    pub fn of_chunk(chunk: &StreamChunk, is_append_only: bool, pk_indices: &[usize]) -> Self {
        if is_append_only {
            // An append-only sink writes only the inserts (the other rows are ignored).
            return Self {
                inserts: chunk.ops().iter().filter(|op| **op == Op::Insert).count(),
                ..Self::default()
            };
        }
        let (deletes, upserts) = upsert_writes(chunk, pk_indices);
        Self {
            inserts: 0,
            upserts: upserts.len(),
            deletes: deletes.len(),
        }
    }

    /// The content of the log of a batch on `table`, or `None` when the batch wrote nothing.
    pub fn log_content(&self, table: &str) -> Option<String> {
        let counters = [
            ("inserts", self.inserts),
            ("upserts", self.upserts),
            ("deletes", self.deletes),
        ];
        if counters.iter().all(|(_, count)| *count == 0) {
            return None;
        }
        let mut content = format!("{{\"table\": {}", json_string(table));
        for (name, count) in counters {
            if count > 0 {
                content.push_str(&format!(", \"{name}\": {count}"));
            }
        }
        content.push('}');
        Some(content)
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::array::StreamChunk;
    use risingwave_common::test_prelude::StreamChunkTestExt;

    use super::*;

    #[test]
    fn test_parse_log_function_name() {
        assert_eq!(
            parse_log_function_name("sink_log").unwrap(),
            r#""sink_log""#
        );
        assert_eq!(
            parse_log_function_name(" Audit.Sink_Log ").unwrap(),
            r#""audit"."sink_log""#
        );
        assert_eq!(
            parse_log_function_name(r#""Audit"."my ""log""""#).unwrap(),
            r#""Audit"."my ""log""""#
        );
        assert_eq!(parse_log_function_name("a$1").unwrap(), r#""a$1""#);
        for invalid in [
            "",
            "a.b.c",
            "a.",
            ".a",
            "1a",
            "a b",
            "a;drop table t",
            "a()",
            r#""a"#,
            r#""""#,
            r#""a"b"#,
        ] {
            assert!(
                parse_log_function_name(invalid).is_err(),
                "`{invalid}` should be rejected"
            );
        }
    }

    #[test]
    fn test_log_statement() {
        assert_eq!(
            log_statement(r#""audit"."sink_log""#),
            r#"SELECT "audit"."sink_log"($1::text, $2::text)"#
        );
    }

    #[test]
    fn test_event_content() {
        assert_eq!(
            event_content("created", &[("sink", "s\"1"), ("table", "public.t")]),
            r#"{"event": "created", "sink": "s\"1", "table": "public.t"}"#
        );
        assert_eq!(
            event_content("initialization", &[]),
            r#"{"event": "initialization"}"#
        );
    }

    #[test]
    fn test_counts_and_content() {
        let chunk = StreamChunk::from_pretty(
            " I
            + 1
            + 2
            U- 3
            U+ 3
            - 4",
        );
        let upsert = BatchCounts::of_chunk(&chunk, false, &[0]);
        assert_eq!(
            upsert,
            BatchCounts {
                inserts: 0,
                upserts: 3,
                deletes: 1
            }
        );
        assert_eq!(
            upsert.log_content("public.t").unwrap(),
            r#"{"table": "public.t", "upserts": 3, "deletes": 1}"#
        );

        let append_only = BatchCounts::of_chunk(&chunk, true, &[0]);
        assert_eq!(
            append_only.log_content("s.\"t\"").unwrap(),
            r#"{"table": "s.\"t\"", "inserts": 2}"#
        );

        let only_deletes = StreamChunk::from_pretty(
            " I
            - 1",
        );
        assert_eq!(
            BatchCounts::of_chunk(&only_deletes, false, &[0])
                .log_content("public.t")
                .unwrap(),
            r#"{"table": "public.t", "deletes": 1}"#
        );
        assert_eq!(
            BatchCounts::of_chunk(&only_deletes, true, &[0]).log_content("public.t"),
            None
        );
        assert_eq!(BatchCounts::default().log_content("public.t"), None);

        // An update delivered as a delete and an insert of the same key is one upsert; a key
        // deleted twice counts once; the key is the primary key of the target table only.
        let delete_insert = StreamChunk::from_pretty(
            " I I
            - 2 20
            + 2 21
            - 5 50
            - 5 50
            - 6 60
            + 7 60",
        );
        assert_eq!(
            BatchCounts::of_chunk(&delete_insert, false, &[0]),
            BatchCounts {
                inserts: 0,
                upserts: 2,
                deletes: 2
            }
        );
        // With the second column as the key, `- 6 60` is followed by `+ 7 60` on the same key.
        assert_eq!(
            BatchCounts::of_chunk(&delete_insert, false, &[1]),
            BatchCounts {
                inserts: 0,
                upserts: 2,
                deletes: 2
            }
        );

        // Inserted then deleted in the batch: only the `DELETE` is sent. Written twice: only the
        // last version is sent.
        let chunk = StreamChunk::from_pretty(
            " I I
            + 8 1
            - 8 1
            + 9 1
            U- 9 1
            U+ 9 2",
        );
        let (deletes, upserts) = upsert_writes(&chunk, &[0]);
        assert_eq!(
            deletes.iter().map(|r| r.to_owned_row()).collect::<Vec<_>>(),
            vec![risingwave_common::row::OwnedRow::new(vec![
                Some(8i64.into()),
                Some(1i64.into())
            ])]
        );
        assert_eq!(
            upserts.iter().map(|r| r.to_owned_row()).collect::<Vec<_>>(),
            vec![risingwave_common::row::OwnedRow::new(vec![
                Some(9i64.into()),
                Some(2i64.into())
            ])]
        );
    }
}
