use std::collections::HashSet;

use sea_orm::{Database, DatabaseConnection};
use sea_orm_migration::prelude::Table as MigrationTable;

use super::*;
use crate::m20261103_000000_function_purity_options::Migration;
use crate::utils::ColumnDefExt;

/// The upstream options of a function declared with the given volatility of the old format.
fn set_volatility(udf: &mut PbUserDefinedFunction, volatility: i32) {
    let immutable = volatility == 1;
    udf.is_immutable = immutable;
    udf.unsafe_skip_materializing_exprs = immutable;
}

// Defines `blobs()`, which encodes the blobs with the generated code of this build, i.e. in the
// upstream format: what the translation of the old format must produce.
include!("test_blobs.rs");

/// The same blobs, encoded by the generated code of a build with the old format.
fn rc11_blobs() -> Vec<(&'static str, Vec<u8>)> {
    include_str!("test_blobs_rc11.txt")
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (name, hex) = line.split_once(' ').unwrap();
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            (name, bytes)
        })
        .collect()
}

fn root(name: &str) -> Root {
    match name {
        "stream_node" => Root::Message(".stream_plan.StreamNode"),
        "column_catalog_array" => Root::ArrayOf(".plan_common.ColumnCatalog"),
        "expr_node_array" => Root::ArrayOf(".expr.ExprNode"),
        "watermark_desc_array" => Root::ArrayOf(".catalog.WatermarkDesc"),
        "stream_source_info" => Root::Message(".catalog.StreamSourceInfo"),
        "webhook_source_info" => Root::Message(".catalog.WebhookSourceInfo"),
        _ => unreachable!(),
    }
}

fn root_type(root: Root) -> (bool, &'static str) {
    match root {
        Root::Message(type_name) => (false, type_name),
        Root::ArrayOf(type_name) => (true, type_name),
    }
}

/// Returns the rewritten blob and the number of translated calls.
fn rewrite(root: Root, bytes: &[u8]) -> Result<(Option<Vec<u8>>, usize), DbErr> {
    let mut rewriter = Rewriter::new(&WIRE_SCHEMA);
    let rewritten = rewriter.rewrite(root, bytes)?;
    Ok((rewritten, rewriter.translated_udfs))
}

fn varint_field(tag: u32, value: u64) -> Vec<u8> {
    let mut bytes = vec![];
    encode_key(tag, WireType::Varint, &mut bytes);
    encode_varint(value, &mut bytes);
    bytes
}

fn bytes_field(tag: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![];
    encode_key(tag, WireType::LengthDelimited, &mut bytes);
    encode_varint(payload.len() as u64, &mut bytes);
    bytes.extend_from_slice(payload);
    bytes
}

/// The fields 15 and 16 keep the meaning that the translation relies on, and the fixtures cover
/// every kind of blob column that is translated.
#[test]
fn test_schema() {
    let set = FileDescriptorSet::decode(risingwave_pb::FILE_DESCRIPTOR_SET).unwrap();
    let udf = set
        .file
        .iter()
        .filter(|file| file.package() == "expr")
        .flat_map(|file| &file.message_type)
        .find(|message| message.name() == "UserDefinedFunction")
        .unwrap();
    for (number, name) in [
        (SKIP_MATERIALIZING_TAG, "unsafe_skip_materializing_exprs"),
        (IS_IMMUTABLE_TAG, "is_immutable"),
    ] {
        let field = udf
            .field
            .iter()
            .find(|field| field.number() as u32 == number)
            .unwrap();
        assert_eq!(field.name(), name);
        assert_eq!(field.r#type(), Type::Bool);
    }

    // Every message type that a field refers to is described: the walk never meets a type that
    // it does not know.
    let fields = &WIRE_SCHEMA.message_fields;
    for (name, message_fields) in fields {
        for child in message_fields.values() {
            assert!(fields.contains_key(child), "{child} in {name}");
        }
    }

    // The message types that can contain the call of a user-defined function.
    let mut reaching = HashSet::from([UDF_MESSAGE]);
    loop {
        let before = reaching.len();
        for (name, fields) in fields {
            if fields
                .values()
                .any(|child| reaching.contains(child.as_str()))
            {
                reaching.insert(name.as_str());
            }
        }
        if reaching.len() == before {
            break;
        }
    }

    let covered: HashSet<_> = rc11_blobs()
        .iter()
        .map(|(name, _)| root_type(root(name)))
        .collect();
    for blob in BLOB_COLUMNS {
        let (is_array, type_name) = root_type(blob.root);
        assert!(reaching.contains(type_name), "{type_name}");
        assert!(covered.contains(&(is_array, type_name)), "{type_name}");
    }
}

/// The blobs written by a build with the old format become, byte for byte, what this build
/// encodes for the same content with the translated options. As the encoding is canonical, this
/// means both that the options are the expected ones and that nothing else has changed.
#[test]
fn test_translate_blobs_of_old_format() {
    let expected: Vec<_> = blobs();
    let old = rc11_blobs();
    assert_eq!(
        old.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        expected.iter().map(|(name, _)| *name).collect::<Vec<_>>()
    );

    for ((name, old), (_, expected)) in old.iter().zip(&expected) {
        assert_ne!(old, expected, "{name}");
        let (rewritten, translated) = rewrite(root(name), old).unwrap();
        let rewritten = rewritten.unwrap();
        assert!(rewritten == *expected, "{name}");

        // `exprs()` has 10 calls with a declared volatility.
        let expected_translated = match *name {
            // The filter and the webhook only hold the last expression, with 2 such calls.
            "stream_node" => 22,
            "webhook_source_info" => 2,
            _ => 10,
        };
        assert_eq!(translated, expected_translated, "{name}");

        // Idempotent.
        assert_eq!(
            rewrite(root(name), &rewritten).unwrap(),
            (None, 0),
            "{name}"
        );
    }

    // And with the generated types, for the stream plan.
    let (rewritten, _) = rewrite(root("stream_node"), &old[0].1).unwrap();
    assert_eq!(
        PbStreamNode::decode(rewritten.unwrap().as_slice()).unwrap(),
        stream_node()
    );
}

/// What this build writes is never touched, whatever the options of the function.
#[test]
fn test_inert_on_upstream_format() {
    for (name, bytes) in blobs() {
        assert_eq!(rewrite(root(name), &bytes).unwrap(), (None, 0), "{name}");
    }

    for (is_immutable, unsafe_skip_materializing_exprs) in
        [(false, false), (true, false), (true, true)]
    {
        let udf = PbUserDefinedFunction {
            name: "f".to_owned(),
            is_immutable,
            unsafe_skip_materializing_exprs,
            ..Default::default()
        };
        let expr = PbExprNode {
            rex_node: Some(RexNode::Udf(udf.into())),
            ..Default::default()
        };
        assert_eq!(
            rewrite(Root::ArrayOf(".expr.ExprNode"), &array(vec![expr])).unwrap(),
            (None, 0)
        );
    }
}

/// The translation does not depend on the order of the fields, and keeps the fields that this
/// build does not know.
#[test]
fn test_translate_any_field_order() {
    let udf = Root::Message(UDF_MESSAGE);
    let name = bytes_field(2, b"f");
    // A field that does not exist, and a child with one.
    let unknown = [varint_field(99, 5), bytes_field(98, &[0x78, 0x02])].concat();
    let child = bytes_field(1, &varint_field(77, 15));
    let rest = [name, unknown, child].concat();
    let flags = [varint_field(15, 1), varint_field(16, 1)].concat();

    for volatility in 0..=8 {
        let old_flag = varint_field(15, volatility);
        let new_flags: &[u8] = if volatility == 1 { &flags } else { &[] };
        for position in [0, rest.len() / 2, rest.len()] {
            // The field boundaries of `rest` are not at `len / 2`: only use the two ends there.
            let position = if position == rest.len() / 2 {
                3
            } else {
                position
            };
            let old = [&rest[..position], &old_flag, &rest[position..]].concat();
            let expected = [&rest[..position], new_flags, &rest[position..]].concat();
            let (rewritten, translated) = rewrite(udf, &old).unwrap();
            if volatility == 0 {
                assert_eq!((rewritten, translated), (None, 0));
            } else {
                assert_eq!(rewritten.unwrap(), expected, "{volatility} at {position}");
                assert_eq!(translated, 1);
            }
        }
    }

    // An explicit `is_immutable = false`, which no build writes, does not win over the
    // translation.
    let old = [
        varint_field(15, 1),
        varint_field(16, 0),
        bytes_field(2, b"f"),
    ]
    .concat();
    let expected = [flags, bytes_field(2, b"f")].concat();
    assert_eq!(rewrite(udf, &old).unwrap().0.unwrap(), expected);
}

/// A blob that cannot be walked is an error, never skipped.
#[test]
fn test_malformed_blob() {
    let (_, stream_node) = rc11_blobs().remove(0);
    let root = root("stream_node");

    // Truncated in a nested message.
    for cut in [1, 2, 10, stream_node.len() / 2] {
        let truncated = &stream_node[..stream_node.len() - cut];
        let error = rewrite(root, truncated).unwrap_err().to_string();
        assert!(error.contains("cannot walk a persisted message"), "{error}");
    }

    // A field that should hold a message but does not.
    let bad_child = bytes_field(3, b"\xff\xff\xff");
    assert!(rewrite(root, &bad_child).is_err());

    // Groups do not exist in proto3.
    let mut group = vec![];
    encode_key(50, WireType::StartGroup, &mut group);
    assert!(rewrite(root, &group).is_err());

    // A fixed-width field that is cut.
    let mut fixed = vec![];
    encode_key(50, WireType::SixtyFourBit, &mut fixed);
    fixed.extend_from_slice(&[0; 7]);
    assert!(rewrite(root, &fixed).is_err());
}

const BLOB_TABLES: [(&str, &str, &[&str]); 5] = [
    ("fragment", "fragment_id", &["stream_node"]),
    ("table", "table_id", &["columns", "webhook_info"]),
    (
        "source",
        "source_id",
        &["columns", "watermark_descs", "source_info"],
    ),
    ("sink", "sink_id", &["columns", "original_target_columns"]),
    ("index", "index_id", &["index_items"]),
];

/// The name in `blobs()` of the content of a blob column.
fn blob_name(blob: &BlobColumn) -> &'static str {
    match (blob.table, blob.column) {
        ("fragment", "stream_node") => "stream_node",
        (_, "columns" | "original_target_columns") => "column_catalog_array",
        ("table", "webhook_info") => "webhook_source_info",
        ("source", "watermark_descs") => "watermark_desc_array",
        ("source", "source_info") => "stream_source_info",
        ("index", "index_items") => "expr_node_array",
        _ => unreachable!(),
    }
}

/// Creates the columns of the meta store that the migration reads, with the types of the real
/// migrations, and without the columns that the migration adds.
async fn create_tables(manager: &SchemaManager<'_>) {
    manager
        .create_table(
            MigrationTable::create()
                .table(Alias::new("function"))
                .col(
                    ColumnDef::new(Alias::new("function_id"))
                        .integer()
                        .primary_key(),
                )
                .col(ColumnDef::new(Alias::new("kind")).string().not_null())
                .col(ColumnDef::new(Alias::new("language")).string().not_null())
                .col(ColumnDef::new(Alias::new("options")).json_binary())
                .to_owned(),
        )
        .await
        .unwrap();
    for (table, id, columns) in BLOB_TABLES {
        let mut create = MigrationTable::create();
        create
            .table(Alias::new(table))
            .col(ColumnDef::new(Alias::new(id)).integer().primary_key());
        for column in columns {
            create.col(ColumnDef::new(Alias::new(*column)).rw_binary(manager));
        }
        manager.create_table(create).await.unwrap();
    }
}

async fn insert_blob(manager: &SchemaManager<'_>, blob: &BlobColumn, id: i32, bytes: Vec<u8>) {
    let exists = Query::select()
        .column(Alias::new(blob.id))
        .from(Alias::new(blob.table))
        .and_where(Expr::col(Alias::new(blob.id)).eq(id))
        .to_owned();
    let backend = manager.get_database_backend();
    let (sql, values) = exists.build_any(&*backend.get_query_builder());
    let exists = manager
        .get_connection()
        .query_one(Statement::from_sql_and_values(backend, sql, values))
        .await
        .unwrap()
        .is_some();
    if exists {
        manager
            .exec_stmt(
                Query::update()
                    .table(Alias::new(blob.table))
                    .value(Alias::new(blob.column), bytes)
                    .and_where(Expr::col(Alias::new(blob.id)).eq(id))
                    .to_owned(),
            )
            .await
            .unwrap();
    } else {
        manager
            .exec_stmt(
                Query::insert()
                    .into_table(Alias::new(blob.table))
                    .columns([Alias::new(blob.id), Alias::new(blob.column)])
                    .values_panic([id.into(), bytes.into()])
                    .to_owned(),
            )
            .await
            .unwrap();
    }
}

async fn read_optional_blob(
    manager: &SchemaManager<'_>,
    blob: &BlobColumn,
    id: i32,
) -> Option<Vec<u8>> {
    let backend = manager.get_database_backend();
    let (sql, values) = Query::select()
        .column(Alias::new(blob.column))
        .from(Alias::new(blob.table))
        .and_where(Expr::col(Alias::new(blob.id)).eq(id))
        .build_any(&*backend.get_query_builder());
    manager
        .get_connection()
        .query_one(Statement::from_sql_and_values(backend, sql, values))
        .await
        .unwrap()
        .unwrap()
        .try_get("", blob.column)
        .unwrap()
}

/// Row 1 of every table: the blobs of the old format. Row 2: blobs without a declared
/// volatility, and nothing in the nullable columns.
async fn insert_old_blobs(manager: &SchemaManager<'_>) {
    let old = rc11_blobs();
    for blob in BLOB_COLUMNS {
        let (_, bytes) = old
            .iter()
            .find(|(name, _)| *name == blob_name(blob))
            .unwrap();
        insert_blob(manager, blob, 1, bytes.clone()).await;
    }
    let untouched = array(vec![udf_call("f", 0, vec![input_ref(0)])]);
    for (table, column) in [("table", "columns"), ("index", "index_items")] {
        let blob = BLOB_COLUMNS
            .iter()
            .find(|blob| blob.table == table && blob.column == column)
            .unwrap();
        insert_blob(manager, blob, 2, untouched.clone()).await;
    }
}

async fn all_blobs(manager: &SchemaManager<'_>) -> Vec<Option<Vec<u8>>> {
    let mut all = vec![];
    for blob in BLOB_COLUMNS {
        all.push(read_optional_blob(manager, blob, 1).await);
    }
    all
}

/// `(function_id, kind, language, options, expected is_immutable, expected
/// unsafe_skip_materializing_exprs, expected options)`.
type FunctionCase = (
    i32,
    &'static str,
    &'static str,
    Option<&'static str>,
    bool,
    bool,
    Option<&'static str>,
);

const FUNCTIONS: &[FunctionCase] = &[
    // Scalar functions that are executed: `IMMUTABLE` keeps its behavior, i.e. pure and not
    // materialized.
    (
        1,
        "Scalar",
        "wasm",
        Some(r#"{"volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        true,
        true,
        Some("{}"),
    ),
    (
        2,
        "Scalar",
        "javascript",
        Some(r#"{"async":"true","batch":"false","volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        true,
        true,
        Some(r#"{"async":"true","batch":"false"}"#),
    ),
    (
        3,
        "Scalar",
        "python",
        Some(r#"{"volatility":"UDF_VOLATILITY_STABLE"}"#),
        false,
        false,
        Some("{}"),
    ),
    (
        4,
        "Scalar",
        "wasm",
        Some(r#"{"volatility":"UDF_VOLATILITY_VOLATILE"}"#),
        false,
        false,
        Some("{}"),
    ),
    // No declared volatility: not touched.
    (5, "Scalar", "wasm", Some("{}"), false, false, Some("{}")),
    (
        6,
        "Scalar",
        "javascript",
        Some(r#"{"batch":"true"}"#),
        false,
        false,
        Some(r#"{"batch":"true"}"#),
    ),
    (7, "Scalar", "python", None, false, false, None),
    // SQL functions are inlined: the options are not read, upstream stores `false`.
    (
        8,
        "Scalar",
        "sql",
        Some(r#"{"volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        false,
        false,
        Some("{}"),
    ),
    (
        9,
        "Table",
        "sql",
        Some(r#"{"volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        false,
        false,
        Some("{}"),
    ),
    // Table functions stay pure, and have nothing to materialize.
    (
        10,
        "Table",
        "wasm",
        Some(r#"{"volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        true,
        false,
        Some("{}"),
    ),
    (
        11,
        "Table",
        "javascript",
        Some(r#"{"volatility":"UDF_VOLATILITY_VOLATILE"}"#),
        false,
        false,
        Some("{}"),
    ),
    // The declaration was never read for aggregate functions.
    (
        12,
        "Aggregate",
        "python",
        Some(r#"{"volatility":"UDF_VOLATILITY_IMMUTABLE"}"#),
        false,
        false,
        Some("{}"),
    ),
    // Not a value that a build has written.
    (
        13,
        "Scalar",
        "wasm",
        Some(r#"{"volatility":"UDF_VOLATILITY_UNSPECIFIED"}"#),
        false,
        false,
        Some("{}"),
    ),
];

async fn insert_old_functions(manager: &SchemaManager<'_>) {
    for (id, kind, language, options, ..) in FUNCTIONS {
        let options: Option<serde_json::Value> =
            options.map(|options| serde_json::from_str(options).unwrap());
        manager
            .exec_stmt(
                Query::insert()
                    .into_table(Alias::new("function"))
                    .columns([
                        Alias::new("function_id"),
                        Alias::new("kind"),
                        Alias::new("language"),
                        Alias::new("options"),
                    ])
                    .values_panic([
                        (*id).into(),
                        (*kind).into(),
                        (*language).into(),
                        options.into(),
                    ])
                    .to_owned(),
            )
            .await
            .unwrap();
    }
}

async fn check_functions(db: &DatabaseConnection) {
    for (id, _, _, _, is_immutable, unsafe_skip_materializing_exprs, options) in FUNCTIONS {
        let backend = db.get_database_backend();
        let row = db
            .query_one(Statement::from_string(
                backend,
                format!(
                    r#"SELECT "options", CAST("is_immutable" AS INTEGER) AS "is_immutable", CAST("unsafe_skip_materializing_exprs" AS INTEGER) AS "unsafe_skip_materializing_exprs" FROM "function" WHERE "function_id" = {id}"#
                ),
            ))
            .await
            .unwrap()
            .unwrap();
        let actual_options: Option<serde_json::Value> = row.try_get("", "options").unwrap();
        let actual: (i32, i32) = (
            row.try_get("", "is_immutable").unwrap(),
            row.try_get("", "unsafe_skip_materializing_exprs").unwrap(),
        );
        assert_eq!(
            actual,
            (
                *is_immutable as i32,
                *unsafe_skip_materializing_exprs as i32
            ),
            "function {id}"
        );
        assert_eq!(
            actual_options,
            options.map(|options| serde_json::from_str::<serde_json::Value>(options).unwrap()),
            "function {id}"
        );
    }
}

#[tokio::test]
async fn test_migrate_store_of_old_format() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let manager = SchemaManager::new(&db);
    create_tables(&manager).await;
    insert_old_functions(&manager).await;
    insert_old_blobs(&manager).await;
    let untouched: Vec<_> = {
        let mut untouched = vec![];
        for blob in BLOB_COLUMNS {
            if matches!(
                (blob.table, blob.column),
                ("table", "columns") | ("index", "index_items")
            ) {
                untouched.push((blob, read_optional_blob(&manager, blob, 2).await));
            }
        }
        untouched
    };

    Migration.up(&manager).await.unwrap();

    check_functions(&db).await;
    let expected = blobs();
    for blob in BLOB_COLUMNS {
        let (_, expected) = expected
            .iter()
            .find(|(name, _)| *name == blob_name(blob))
            .unwrap();
        let actual = read_optional_blob(&manager, blob, 1).await.unwrap();
        assert!(actual == *expected, "{}.{}", blob.table, blob.column);
    }
    for (blob, before) in &untouched {
        assert_eq!(read_optional_blob(&manager, blob, 2).await, *before);
    }
    // The nullable columns of the second row are still null.
    for blob in BLOB_COLUMNS {
        if blob.table == "table" && blob.column == "webhook_info" {
            assert_eq!(read_optional_blob(&manager, blob, 2).await, None);
        }
    }

    // Applying the translation again changes nothing.
    let before = all_blobs(&manager).await;
    rewrite_persisted_exprs(&manager).await.unwrap();
    translate_function_rows(&manager).await.unwrap();
    assert_eq!(all_blobs(&manager).await, before);
    check_functions(&db).await;
}

/// A blob that cannot be walked fails the migration before anything is written.
#[tokio::test]
async fn test_migration_fails_on_malformed_blob() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let manager = SchemaManager::new(&db);
    create_tables(&manager).await;
    insert_old_functions(&manager).await;
    insert_old_blobs(&manager).await;

    // The last blob column that is walked.
    let last = BLOB_COLUMNS.last().unwrap();
    let mut truncated = read_optional_blob(&manager, last, 1).await.unwrap();
    truncated.pop();
    insert_blob(&manager, last, 3, truncated).await;
    let before = all_blobs(&manager).await;

    let error = Migration.up(&manager).await.unwrap_err().to_string();
    assert!(
        error.contains("failed to translate `index`.`index_items` of id 3"),
        "{error}"
    );
    assert_eq!(all_blobs(&manager).await, before);
    assert!(
        !manager
            .has_column("function", "is_immutable")
            .await
            .unwrap()
    );
}

/// Not a test: measures the walk, to estimate the duration of the migration.
/// `cargo test -p risingwave_meta_model_migration --release -- --ignored --nocapture measure`
#[test]
#[ignore]
fn measure_rewrite() {
    let (_, small) = rc11_blobs().remove(0);
    // A plan with calls of WASM functions, each one embedding a binary of 1 MiB.
    let wasm_calls: Vec<_> = (0..8)
        .map(|i| {
            let mut expr = udf_call("f", 0, vec![input_ref(i)]);
            let Some(RexNode::Udf(udf)) = &mut expr.rex_node else {
                unreachable!()
            };
            udf.compressed_binary = Some(vec![0x78; 1 << 20]);
            // The old format, `IMMUTABLE`: the same bytes as this flag.
            udf.unsafe_skip_materializing_exprs = true;
            expr
        })
        .collect();
    let large = PbStreamNode {
        node_body: Some(PbNodeBody::Project(
            PbProjectNode {
                select_list: wasm_calls,
                ..Default::default()
            }
            .into(),
        )),
        ..Default::default()
    }
    .encode_to_vec();

    for (name, blob, rounds) in [("small", small, 20000), ("large", large, 50)] {
        let start = std::time::Instant::now();
        let mut out_len = 0;
        for _ in 0..rounds {
            let (rewritten, _) = rewrite(root("stream_node"), &blob).unwrap();
            out_len = rewritten.unwrap().len();
        }
        let elapsed = start.elapsed();
        let bytes = blob.len() * rounds;
        println!(
            "{name}: {} bytes -> {out_len} bytes, {:?} per blob, {:.0} MiB/s",
            blob.len(),
            elapsed / rounds as u32,
            bytes as f64 / (1 << 20) as f64 / elapsed.as_secs_f64()
        );
    }
}
