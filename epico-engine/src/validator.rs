//! Shared, non-instantiating validation for Epico component artifacts.
//!
//! Uses `wasmparser::Validator` directly (pure bytecode + Component Model type
//! checking, zero Cranelift native codegen) so `epico validate`, build/compose
//! preflight, and runtime load validate every component and edge in
//! milliseconds instead of compiling native code 3-4 times per run.

use anyhow::{bail, Context, Result};
use std::collections::HashMap;
use std::path::Path;
use wasmparser::types::{
    ComponentDefinedType, ComponentEntityType, ComponentValType, Types,
};
use wasmparser::{PrimitiveValType, Validator, WasmFeatures};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordInfo {
    /// `(field name, scalar type, optional)` in declaration order.
    pub fields: Vec<(String, String, bool)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageSignature {
    pub stage_name: String,
    pub wasm_path: String,
    pub input: RecordInfo,
    pub output: RecordInfo,
    pub is_stateful: bool,
}

pub fn validate_pipeline_components(
    stages: &[(String, String)],
    edges: &[(String, String)],
) -> Result<Vec<String>> {
    if stages.is_empty() {
        bail!("pipeline is empty");
    }
    let mut report = Vec::with_capacity(stages.len() + edges.len());
    let mut signatures = Vec::with_capacity(stages.len());
    for (stage_name, wasm_path) in stages {
        let sig = introspect_component(stage_name, Path::new(wasm_path))?;
        let fn_name = if sig.is_stateful {
            "process-stateful"
        } else {
            "process-event"
        };
        report.push(format!(
            "[{stage_name}] OK: {fn_name} ({} fields in, {} fields out)",
            sig.input.fields.len(),
            sig.output.fields.len()
        ));
        signatures.push(sig);
    }
    validate_signatures(&signatures, edges, &mut report)?;
    Ok(report)
}

/// Compose the externally visible signature of a physical worker chain.
/// Every internal adjacency is checked; callers see the first half's input and
/// the last half's output, which is the actual contract at transport edges.
pub fn compose_stage_signatures(
    stage_name: &str,
    chain: &[StageSignature],
    report: &mut Vec<String>,
) -> Result<StageSignature> {
    let first = chain.first().with_context(|| {
        format!("physical stage {stage_name:?} has no component halves")
    })?;
    let last = chain.last().expect("non-empty chain checked above");
    if chain.len() > 1 {
        let internal_edges: Vec<(String, String)> = chain
            .windows(2)
            .map(|pair| (pair[0].stage_name.clone(), pair[1].stage_name.clone()))
            .collect();
        validate_signatures(chain, &internal_edges, report)?;
    }
    Ok(StageSignature {
        stage_name: stage_name.to_string(),
        wasm_path: chain
            .iter()
            .map(|part| part.wasm_path.as_str())
            .collect::<Vec<_>>()
            .join(" + "),
        input: first.input.clone(),
        output: last.output.clone(),
        is_stateful: chain.iter().any(|part| part.is_stateful),
    })
}

pub fn validate_pipeline_component_chains(
    stages: &[(String, Vec<(String, String)>)],
    edges: &[(String, String)],
) -> Result<Vec<String>> {
    if stages.is_empty() {
        bail!("pipeline is empty");
    }
    let mut report = Vec::new();
    let mut signatures = Vec::with_capacity(stages.len());
    for (physical_name, halves) in stages {
        let mut chain = Vec::with_capacity(halves.len());
        for (logical_name, wasm_path) in halves {
            let signature = introspect_component(logical_name, Path::new(wasm_path))?;
            let fn_name = if signature.is_stateful {
                "process-stateful"
            } else {
                "process-event"
            };
            report.push(format!(
                "[{physical_name}::{logical_name}] OK: {fn_name} ({} fields in, {} fields out)",
                signature.input.fields.len(),
                signature.output.fields.len(),
            ));
            chain.push(signature);
        }
        signatures.push(compose_stage_signatures(physical_name, &chain, &mut report)?);
    }
    validate_signatures(&signatures, edges, &mut report)?;
    Ok(report)
}

pub fn validate_signatures(
    signatures: &[StageSignature],
    edges: &[(String, String)],
    report: &mut Vec<String>,
) -> Result<()> {
    let by_name: HashMap<&str, &StageSignature> = signatures
        .iter()
        .map(|signature| (signature.stage_name.as_str(), signature))
        .collect();
    if by_name.len() != signatures.len() {
        bail!("stage signatures contain duplicate logical names");
    }

    for (from, to) in edges {
        let producer = by_name.get(from.as_str()).with_context(|| {
            format!("edge {from:?} -> {to:?} references unknown producer {from:?}")
        })?;
        let consumer = by_name.get(to.as_str()).with_context(|| {
            format!("edge {from:?} -> {to:?} references unknown consumer {to:?}")
        })?;
        let output_fields: HashMap<&str, (&str, bool)> = producer
            .output
            .fields
            .iter()
            .map(|(name, ty, optional)| (name.as_str(), (ty.as_str(), *optional)))
            .collect();

        for (field, needed_ty, needed_optional) in &consumer.input.fields {
            match output_fields.get(field.as_str()) {
                Some((actual_ty, actual_optional)) if actual_ty != needed_ty => bail!(
                    "PIPELINE TYPE ERROR: {from} -> {to}: field {field:?} has output type \
                     {actual_ty:?}, but input requires {needed_ty:?}"
                ),
                Some((_, true)) if !needed_optional => bail!(
                    "PIPELINE TYPE ERROR: {from} -> {to}: optional output field {field:?} \
                     cannot feed a required input"
                ),
                Some(_) => {}
                None if !needed_optional => bail!(
                    "PIPELINE TYPE ERROR: {from} -> {to}: required input field {field:?} \
                     ({needed_ty}) is absent from the producer output"
                ),
                None => {}
            }
        }
        report.push(format!("[{from} -> {to}] types compatible"));
    }
    Ok(())
}

pub fn introspect_component(stage_name: &str, wasm_path: &Path) -> Result<StageSignature> {
    let bytes = std::fs::read(wasm_path)
        .with_context(|| format!("[{stage_name}] reading {}", wasm_path.display()))?;
    introspect_component_bytes(stage_name, &bytes).map(|mut signature| {
        signature.wasm_path = wasm_path.display().to_string();
        signature
    })
}

pub fn introspect_component_bytes(stage_name: &str, bytes: &[u8]) -> Result<StageSignature> {
    let mut validator = Validator::new_with_features(WasmFeatures::all());
    let types = validator
        .validate_all(bytes)
        .with_context(|| format!("[{stage_name}] artifact is not a valid WebAssembly component"))?;

    let root = types.as_ref();
    let mut process_instance_id = None;
    for interface_name in ["epico:pipeline/process@0.1.0", "epico:pipeline/process"] {
        if let Some(entity) = root.component_entity_type_of_export(interface_name) {
            match entity {
                ComponentEntityType::Instance(id) => {
                    process_instance_id = Some(id);
                    break;
                }
                other => bail!(
                    "[{stage_name}] export {interface_name:?} has wrong kind: expected \
                     component instance, got {other:?}"
                ),
            }
        }
    }
    let instance_id = process_instance_id.with_context(|| {
        format!("[{stage_name}] component does not export epico:pipeline/process")
    })?;
    let instance_ty = &types[instance_id];
    let (is_stateful, fn_name, process_entity) =
        if let Some(ent) = instance_ty.exports.get("process-stateful") {
            (true, "process-stateful", ent)
        } else if let Some(ent) = instance_ty.exports.get("process-event") {
            (false, "process-event", ent)
        } else {
            bail!(
                "[{stage_name}] process interface has neither process-event nor process-stateful export"
            );
        };
    let ComponentEntityType::Func(func_id) = *process_entity else {
        bail!("[{stage_name}] {fn_name} export is not a component function");
    };
    let func_ty = &types[func_id];

    let expected_params = if is_stateful { 3 } else { 2 };
    if func_ty.params.len() != expected_params {
        bail!(
            "[{stage_name}] {fn_name} has {} parameters; expected exactly {expected_params}",
            func_ty.params.len()
        );
    }
    if func_ty.results.len() != 1 {
        bail!(
            "[{stage_name}] {fn_name} has {} results; expected one result tuple",
            func_ty.results.len()
        );
    }
    let result_ty = func_ty.results[0].1;

    let input = record_info(&types, stage_name, "parameter 0 (event)", func_ty.params[0].1)?;
    validate_bench_ctx(&types, stage_name, "parameter 1 (bench-ctx)", func_ty.params[1].1)?;
    if is_stateful {
        validate_state_blob(&types, stage_name, "parameter 2 (state)", func_ty.params[2].1)?;
    }

    let ComponentValType::Type(tuple_id) = result_ty else {
        bail!("[{stage_name}] {fn_name} result must be a tuple");
    };
    let ComponentDefinedType::Tuple(tuple) = &types[tuple_id] else {
        bail!("[{stage_name}] {fn_name} result must be a tuple");
    };
    let expected_tuple = if is_stateful { 3 } else { 2 };
    if tuple.types.len() != expected_tuple {
        bail!(
            "[{stage_name}] {fn_name} result tuple has {} fields; expected {expected_tuple}",
            tuple.types.len()
        );
    }
    let output = record_info(
        &types,
        stage_name,
        "result tuple field 0 (event)",
        tuple.types[0],
    )?;
    validate_bench_ctx(
        &types,
        stage_name,
        "result tuple field 1 (bench-ctx)",
        tuple.types[1],
    )?;
    if is_stateful {
        validate_state_blob(
            &types,
            stage_name,
            "result tuple field 2 (state)",
            tuple.types[2],
        )?;
    }

    Ok(StageSignature {
        stage_name: stage_name.to_string(),
        wasm_path: "<memory>".to_string(),
        input,
        output,
        is_stateful,
    })
}

fn validate_state_blob(
    types: &Types,
    stage: &str,
    location: &str,
    ty: ComponentValType,
) -> Result<()> {
    let ComponentValType::Type(opt_id) = ty else {
        bail!("[{stage}] {location} must be option<list<u8>>");
    };
    let ComponentDefinedType::Option(inner) = &types[opt_id] else {
        bail!("[{stage}] {location} must be option<list<u8>>");
    };
    let ComponentValType::Type(list_id) = *inner else {
        bail!("[{stage}] {location} must be option<list<u8>>");
    };
    let ComponentDefinedType::List(elem) = &types[list_id] else {
        bail!("[{stage}] {location} must be option<list<u8>>");
    };
    if !matches!(elem, ComponentValType::Primitive(PrimitiveValType::U8)) {
        bail!("[{stage}] {location} must be option<list<u8>>");
    }
    Ok(())
}

fn validate_bench_ctx(
    types: &Types,
    stage: &str,
    location: &str,
    ty: ComponentValType,
) -> Result<()> {
    let ComponentValType::Type(id) = ty else {
        bail!("[{stage}] {location} must be a bench-ctx record");
    };
    let ComponentDefinedType::Record(record) = &types[id] else {
        bail!("[{stage}] {location} must be a bench-ctx record");
    };
    for expected in ["bench-ts-wall", "bench-ts", "bench-seq", "bench-hops"] {
        if !record.fields.keys().any(|k| k.as_str() == expected) {
            bail!("[{stage}] {location} is missing required field {expected:?}");
        }
    }
    Ok(())
}

fn record_info(
    types: &Types,
    stage: &str,
    location: &str,
    ty: ComponentValType,
) -> Result<RecordInfo> {
    let ComponentValType::Type(id) = ty else {
        bail!("[{stage}] {location} must be a record, got {ty:?}");
    };
    let ComponentDefinedType::Record(record) = &types[id] else {
        bail!("[{stage}] {location} must be a record, got {:?}", types[id]);
    };
    let mut fields = Vec::with_capacity(record.fields.len());
    for (name, field_ty) in &record.fields {
        let (inner_ty, optional) = match *field_ty {
            ComponentValType::Type(inner_id) => match &types[inner_id] {
                ComponentDefinedType::Option(inner) => (*inner, true),
                _ => (*field_ty, false),
            },
            other => (other, false),
        };
        let scalar = scalar_name(inner_ty)
            .with_context(|| format!("[{stage}] unsupported type at {location}.{name}"))?;
        fields.push((name.to_string(), scalar.to_string(), optional));
    }
    Ok(RecordInfo { fields })
}

fn scalar_name(ty: ComponentValType) -> Result<&'static str> {
    let ComponentValType::Primitive(prim) = ty else {
        bail!("expected a supported scalar or option<scalar>, got {ty:?}");
    };
    Ok(match prim {
        PrimitiveValType::String => "string",
        PrimitiveValType::F64 => "f64",
        PrimitiveValType::F32 => "f32",
        PrimitiveValType::U64 => "u64",
        PrimitiveValType::U32 => "u32",
        PrimitiveValType::S64 => "s64",
        PrimitiveValType::S32 => "s32",
        PrimitiveValType::Bool => "bool",
        other => bail!("expected a supported scalar or option<scalar>, got {other:?}"),
    })
}
