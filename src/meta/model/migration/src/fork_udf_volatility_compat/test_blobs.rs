// Builds one blob per kind of blob column that can hold the call of a user-defined function, with
// calls of every declared volatility.
//
// This file is included by the tests of `fork_udf_volatility_compat`, and was compiled as is
// against the protos of a build that stored `UdfVolatility` to produce `test_blobs_rc11.txt`:
// the includer provides `set_volatility`, the only part that depends on the format, and brings
// `prost::Message` into scope.

use prost::encoding::{WireType, encode_key, encode_varint};
use risingwave_pb::catalog::{PbStreamSourceInfo, PbTable, PbWatermarkDesc, PbWebhookSourceInfo};
use risingwave_pb::data::PbDataType;
use risingwave_pb::data::data_type::PbTypeName;
use risingwave_pb::expr::expr_node::{PbType, RexNode};
use risingwave_pb::expr::{PbExprNode, PbFunctionCall, PbUdfExprVersion, PbUserDefinedFunction};
use risingwave_pb::plan_common::column_desc::GeneratedOrDefaultColumn;
use risingwave_pb::plan_common::{
    PbColumnCatalog, PbColumnDesc, PbDefaultColumnDesc, PbExternalTableDesc, PbGeneratedColumnDesc,
};
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbFilterNode, PbMaterializeNode, PbProjectNode, PbStreamNode};

/// `UDF_VOLATILITY_UNSPECIFIED`, `_IMMUTABLE`, `_STABLE` and `_VOLATILE`.
const VOLATILITIES: [(&str, i32); 4] = [
    ("unspecified", 0),
    ("immutable", 1),
    ("stable", 2),
    ("volatile", 3),
];

fn int32() -> Option<PbDataType> {
    Some(PbDataType {
        type_name: PbTypeName::Int32 as i32,
        is_nullable: true,
        ..Default::default()
    })
}

fn input_ref(index: u32) -> PbExprNode {
    PbExprNode {
        function_type: PbType::Unspecified as i32,
        return_type: int32(),
        rex_node: Some(RexNode::InputRef(index)),
    }
}

fn udf_call(name: &str, volatility: i32, children: Vec<PbExprNode>) -> PbExprNode {
    let mut udf = PbUserDefinedFunction {
        arg_names: children.iter().map(|_| "v".to_owned()).collect(),
        arg_types: children.iter().map(|_| int32().unwrap()).collect(),
        children,
        name: name.to_owned(),
        language: "wasm".to_owned(),
        identifier: Some(format!("{name}(int4)->int4")),
        // Bytes that look like the fields to translate must be left alone in a `bytes` field.
        compressed_binary: Some(vec![0x78, 0x01, 0x78, 0x02, 0x80, 0x01, 0x01, 0xff, 0x00]),
        is_batched: Some(false),
        version: PbUdfExprVersion::NameInRuntime as i32,
        ..Default::default()
    };
    set_volatility(&mut udf, volatility);
    PbExprNode {
        function_type: PbType::Unspecified as i32,
        return_type: int32(),
        rex_node: Some(RexNode::Udf(udf.into())),
    }
}

/// One call per volatility, and calls nested in the arguments of another function.
fn exprs(prefix: &str) -> Vec<PbExprNode> {
    let name = |suffix: &str| format!("{prefix}_{suffix}");
    let mut exprs: Vec<_> = VOLATILITIES
        .iter()
        .map(|(suffix, volatility)| udf_call(&name(suffix), *volatility, vec![input_ref(0)]))
        .collect();
    exprs.push(udf_call(
        &name("outer_immutable"),
        1,
        vec![udf_call(
            &name("middle_stable"),
            2,
            vec![udf_call(&name("inner_immutable"), 1, vec![input_ref(1)])],
        )],
    ));
    exprs.push(udf_call(
        &name("outer_volatile"),
        3,
        vec![
            udf_call(&name("inner_immutable"), 1, vec![]),
            udf_call(&name("inner_unspecified"), 0, vec![input_ref(2)]),
        ],
    ));
    exprs.push(PbExprNode {
        function_type: PbType::Add as i32,
        return_type: int32(),
        rex_node: Some(RexNode::FuncCall(PbFunctionCall {
            children: vec![
                udf_call(&name("in_add_immutable"), 1, vec![input_ref(0)]),
                udf_call(&name("in_add_volatile"), 3, vec![input_ref(0)]),
            ],
        })),
    });
    exprs
}

fn column_descs(prefix: &str) -> Vec<PbColumnDesc> {
    exprs(prefix)
        .into_iter()
        .enumerate()
        .map(|(index, expr)| PbColumnDesc {
            column_type: int32(),
            column_id: index as i32,
            name: format!("c{index}"),
            generated_or_default_column: Some(if index % 2 == 0 {
                GeneratedOrDefaultColumn::GeneratedColumn(PbGeneratedColumnDesc {
                    expr: Some(expr),
                })
            } else {
                GeneratedOrDefaultColumn::DefaultColumn(PbDefaultColumnDesc {
                    expr: Some(expr),
                    ..Default::default()
                })
            }),
            ..Default::default()
        })
        .collect()
}

fn columns(prefix: &str) -> Vec<PbColumnCatalog> {
    column_descs(prefix)
        .into_iter()
        .map(|column_desc| PbColumnCatalog {
            column_desc: Some(column_desc),
            is_hidden: false,
        })
        .collect()
}

fn stream_node() -> PbStreamNode {
    let filter = PbStreamNode {
        identity: "StreamFilter".to_owned(),
        node_body: Some(PbNodeBody::Filter(
            PbFilterNode {
                search_condition: exprs("filter").pop(),
            }
            .into(),
        )),
        ..Default::default()
    };
    let project = PbStreamNode {
        identity: "StreamProject".to_owned(),
        node_body: Some(PbNodeBody::Project(
            PbProjectNode {
                select_list: exprs("project"),
                noop_update_hint: true,
                ..Default::default()
            }
            .into(),
        )),
        input: vec![filter],
        ..Default::default()
    };
    PbStreamNode {
        identity: "StreamMaterialize".to_owned(),
        node_body: Some(PbNodeBody::Materialize(
            PbMaterializeNode {
                table: Some(PbTable {
                    name: "t".to_owned(),
                    columns: columns("state_table"),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .into(),
        )),
        input: vec![project],
        ..Default::default()
    }
}

/// The wrapper generated by `derive_array_from_blob!` in the meta model.
fn array<M: prost::Message>(elements: Vec<M>) -> Vec<u8> {
    let mut bytes = vec![];
    for element in elements {
        encode_key(1, WireType::LengthDelimited, &mut bytes);
        encode_varint(element.encoded_len() as u64, &mut bytes);
        element.encode(&mut bytes).unwrap();
    }
    bytes
}

/// The blobs, with the name of the kind of blob column that each one stands for.
fn blobs() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("stream_node", stream_node().encode_to_vec()),
        ("column_catalog_array", array(columns("column"))),
        ("expr_node_array", array(exprs("index_item"))),
        (
            "watermark_desc_array",
            array(
                exprs("watermark")
                    .into_iter()
                    .map(|expr| PbWatermarkDesc {
                        watermark_idx: 1,
                        expr: Some(expr),
                        ..Default::default()
                    })
                    .collect(),
            ),
        ),
        (
            "stream_source_info",
            PbStreamSourceInfo {
                external_table: Some(PbExternalTableDesc {
                    columns: column_descs("external_table"),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        (
            "webhook_source_info",
            PbWebhookSourceInfo {
                signature_expr: exprs("webhook").pop(),
                wait_for_persistence: true,
                ..Default::default()
            }
            .encode_to_vec(),
        ),
    ]
}
