// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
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

use std::fs;
use std::path::Path;

fn main() {
    let spec_path = Path::new("openapi.yaml");
    println!("cargo::rerun-if-changed={}", spec_path.display());

    let yaml = fs::read_to_string(spec_path).expect("failed to read OpenAPI spec");
    let mut spec: serde_yaml::Value =
        serde_yaml::from_str(&yaml).expect("failed to parse OpenAPI spec");

    // Progenitor doesn't support multiple media types per operation or
    // heterogeneous response schemas. Adapt the generator input below.
    strip_non_json_media_types(&mut spec);
    preserve_query_request_properties(&mut spec);
    expand_default_error_responses(&mut spec);
    unify_error_response_schemas(&mut spec);
    normalize_mutation_success_transport(&mut spec);
    unify_success_response_schemas(&mut spec);
    mark_openapi_code_fences_as_text(&mut spec);

    let openapi: openapiv3::OpenAPI =
        serde_yaml::from_value(spec).expect("failed to deserialize filtered spec");

    let mut generator = progenitor::Generator::default();
    let tokens = generator
        .generate_tokens(&openapi)
        .expect("failed to generate client");

    let mut ast: syn::File = syn::parse2(tokens).expect("failed to parse generated tokens");
    let native =
        std::env::var("CARGO_CFG_TARGET_ARCH").expect("missing target architecture") != "wasm32";
    if native {
        inject_request_admission(&mut ast);
    }
    preserve_lookup_signatures(&mut ast);
    let mut code = prettyplease::unparse(&ast);
    inject_create_index_validation(&mut code);
    inject_create_table_validation(&mut code);
    inject_mutation_success_decoding(&mut code);
    inject_artifact_replacement_decoding(&mut code);
    inject_table_restore_policy(&mut code);
    if native {
        let constructor = "reqwest::ClientBuilder::new().connect_timeout(dur)";
        assert_eq!(code.matches(constructor).count(), 1);
        code = code.replace(
            constructor,
            "crate::owned_http_client_builder().connect_timeout(dur)",
        );
    }

    let out_dir = std::env::var("OUT_DIR").unwrap();
    let out_path = Path::new(&out_dir).join("client.rs");
    fs::write(&out_path, code).expect("failed to write generated client");
}

// Progenitor makes optional query parameters positional. Keep the previous
// methods as thin delegates so both forms use one generated request and one
// admission permit, including when a filter is denied.
fn preserve_lookup_signatures(file: &mut syn::File) {
    let mut count = 0;
    for item in &mut file.items {
        let syn::Item::Impl(client) = item else {
            continue;
        };
        if client.trait_.is_some()
            || !matches!(&*client.self_ty, syn::Type::Path(p) if p.path.is_ident("Client"))
        {
            continue;
        }
        let mut delegates = Vec::new();
        for member in &mut client.items {
            let syn::ImplItem::Fn(method) = member else {
                continue;
            };
            if method.sig.ident != "lookup_key"
                && method.sig.ident != "lookup_namespace_table_document"
            {
                continue;
            }
            let mut delegate = method.clone();
            let filter = delegate.sig.inputs.pop().unwrap().into_value();
            assert!(
                matches!(filter, syn::FnArg::Typed(arg) if matches!(&*arg.pat, syn::Pat::Ident(p) if p.ident == "filter_query"))
            );
            let filtered = quote::format_ident!("{}_with_filter_query", method.sig.ident);
            method.sig.ident = filtered.clone();
            let args = delegate.sig.inputs.iter().skip(1).map(|arg| {
                let syn::FnArg::Typed(arg) = arg else {
                    panic!("unexpected lookup argument")
                };
                let syn::Pat::Ident(name) = &*arg.pat else {
                    panic!("unnamed lookup argument")
                };
                &name.ident
            });
            delegate.block = syn::parse_quote!({ self.#filtered(#(#args,)* None).await });
            delegate.attrs = vec![
                syn::parse_quote!(#[doc = "Look up one document without a public field filter."]),
            ];
            delegates.push(syn::ImplItem::Fn(delegate));
            count += 1;
        }
        client.items.extend(delegates);
    }
    assert_eq!(count, 2, "document lookup operations changed");
}

// Adapt the generator AST, never the generated output. Every request acquires
// before URL/body construction, and transfers the permit into the response body.
fn inject_request_admission(file: &mut syn::File) {
    use syn::visit_mut::{self, VisitMut};
    struct Transport {
        count: usize,
    }
    impl VisitMut for Transport {
        fn visit_expr_mut(&mut self, expression: &mut syn::Expr) {
            if let syn::Expr::Await(awaited) = expression {
                if let syn::Expr::MethodCall(call) = &*awaited.base {
                    if call.method == "exec" {
                        assert!(
                            matches!(&*call.receiver, syn::Expr::Path(p) if p.path.is_ident("self"))
                        );
                        let original = expression.clone();
                        *expression = syn::parse_quote! {
                            { let response = #original; match __antfly_admission_permit { Some(permit) => crate::request_admission::retain_response(response, permit), None => response } }
                        };
                        self.count += 1;
                        return;
                    }
                }
            }
            visit_mut::visit_expr_mut(self, expression);
        }
    }
    let mut fields = 0;
    let mut constructors = 0;
    let mut methods = 0;
    for item in &mut file.items {
        match item {
            syn::Item::Struct(item) if item.ident == "Client" => {
                let syn::Fields::Named(named) = &mut item.fields else {
                    panic!("Client fields changed")
                };
                named.named.push(
                    syn::parse_quote! { pub(crate) admission: Option<crate::RequestAdmission> },
                );
                fields += 1;
            }
            syn::Item::Impl(item)
                if matches!(&*item.self_ty, syn::Type::Path(p) if p.path.is_ident("Client"))
                    && item.trait_.is_none() =>
            {
                for member in &mut item.items {
                    let syn::ImplItem::Fn(function) = member else {
                        continue;
                    };
                    if function.sig.ident == "new_with_client" {
                        let Some(syn::Stmt::Expr(syn::Expr::Struct(value), None)) =
                            function.block.stmts.last_mut()
                        else {
                            panic!("Client constructor changed")
                        };
                        assert!(value.path.is_ident("Self"));
                        value.fields.push(syn::parse_quote! { admission: None });
                        constructors += 1;
                    }
                    if function.sig.asyncness.is_some() {
                        let mut transport = Transport { count: 0 };
                        transport.visit_block_mut(&mut function.block);
                        assert_eq!(
                            transport.count, 1,
                            "every async operation must have one transport"
                        );
                        function.block.stmts.insert(
                            0,
                            syn::parse_quote! {
                                let __antfly_admission_permit = match &self.admission { Some(owner) => Some(owner.acquire().await.map_err(|error| Error::Custom(error.to_string()))?), None => None };
                            },
                        );
                        methods += 1;
                    }
                }
            }
            _ => {}
        }
    }
    assert_eq!(fields, 1);
    assert_eq!(constructors, 1);
    assert!(methods > 0, "no generated requests were protected");
}

// Typify's handling of negative query admission constraints can narrow the
// generated request to only the fields common to the negated alternatives,
// silently dropping filters and aggregations during serde roundtrips. Keep the
// server's wire schema unchanged; omit these server-side validation assertions
// only from generator input so all declared request properties remain available.
fn preserve_query_request_properties(spec: &mut serde_yaml::Value) {
    fn remove_negation(value: &mut serde_yaml::Value) {
        match value {
            serde_yaml::Value::Mapping(map) => {
                map.remove(serde_yaml::Value::String("not".into()));
                for value in map.values_mut() {
                    remove_negation(value);
                }
            }
            serde_yaml::Value::Sequence(values) => {
                for value in values {
                    remove_negation(value);
                }
            }
            _ => {}
        }
    }
    for name in ["QueryRequest", "GlobalStatefulQueryRequest"] {
        remove_negation(&mut spec["components"]["schemas"][name]);
    }
}

// Progenitor includes `default` in its success response set, so a typed 200
// response plus a distinct default error body makes client generation panic.
// Keep the public OpenAPI contract intact and use error ranges only in the
// Rust generator input.
fn expand_default_error_responses(spec: &mut serde_yaml::Value) {
    use serde_yaml::Value;

    for methods in spec["paths"].as_mapping_mut().expect("paths").values_mut() {
        let Some(methods) = methods.as_mapping_mut() else {
            continue;
        };
        for operation in methods.values_mut() {
            let Some(id) = operation.get("operationId").and_then(Value::as_str) else {
                continue;
            };
            let sql_error = matches!(
                id,
                "openSQLConnection"
                    | "closeSQLConnection"
                    | "prepareSQL"
                    | "executePreparedSQL"
                    | "closePreparedSQL"
                    | "getSQLCatalogOperation"
                    | "pollSQLNotifications"
            );
            let Some(responses) = operation
                .get_mut("responses")
                .and_then(Value::as_mapping_mut)
            else {
                continue;
            };
            let default_key = Value::String("default".into());
            let changefeed_error = responses
                .get(&default_key)
                .and_then(|response| response.get("$ref"))
                .and_then(Value::as_str)
                == Some("#/components/responses/ChangefeedError");
            if !sql_error && !changefeed_error {
                continue;
            }
            let default = responses
                .remove(&default_key)
                .expect("operation has a default error response");
            for range in ["4XX", "5XX"] {
                assert!(
                    responses
                        .insert(Value::String(range.into()), default.clone())
                        .is_none(),
                    "default error range already exists"
                );
            }
        }
    }
}

// Keep the public wire contract intact. Progenitor requires homogeneous success
// types, so generate raw transport branches and replace only their decoders with
// our status-directed typed decoder (including the bodyless DELETE response).
fn normalize_mutation_success_transport(spec: &mut serde_yaml::Value) {
    for methods in spec["paths"].as_mapping_mut().unwrap().values_mut() {
        for operation in methods.as_mapping_mut().unwrap().values_mut() {
            let Some(id) = operation.get("operationId").and_then(|id| id.as_str()) else {
                continue;
            };
            if ![
                "createTable",
                "dropTable",
                "updateSchema",
                "patchSchema",
                "createNamespaceTable",
                "dropNamespaceTable",
                "updateNamespaceTableSchema",
                "patchNamespaceTableSchema",
            ]
            .contains(&id)
            {
                continue;
            }
            for (status, response) in operation["responses"].as_mapping_mut().unwrap() {
                let status = status.as_str().unwrap_or_default();
                if !status.starts_with('2') {
                    continue;
                }
                *response = serde_yaml::from_str("description: Mutation success\ncontent:\n  application/octet-stream:\n    schema:\n      type: string\n      format: binary\n").unwrap();
            }
        }
    }
}

fn inject_table_restore_policy(code: &mut String) {
    let table = "crate::decode_table_restore(response, body, idempotency_key.map(|key| key.as_str())).await";
    let by_id = "crate::decode_restore_receipt(response, crate::RestoreReceipt::ById(job_id.as_str())).await";
    let cluster = "crate::decode_restore_receipt(response, crate::RestoreReceipt::Cluster(body.backup_id.as_str(), idempotency_key.map(|key| key.as_str()))).await";
    for (method, status, decoder) in [
        ("restore_table", 202, table),
        ("restore_namespace_table", 202, table),
        ("restore", 202, cluster),
        ("get_restore_job", 200, by_id),
        ("cancel_restore_job", 200, by_id),
        (
            "list_restore_jobs",
            200,
            "crate::decode_restore_list(response).await",
        ),
    ] {
        let anchor = format!("    pub async fn {method}<'a>(");
        assert_eq!(code.matches(&anchor).count(), 1);
        let start = code.find(&anchor).unwrap();
        let end = start + code[start..].find("\n    }").expect("restore method end");
        let original = &code[start..end];
        let accepted = format!("{status}u16 => ResponseValue::from_response(response).await,");
        assert_eq!(original.matches(&accepted).count(), 1, "{method}");
        let mut rewritten = original.replace(&accepted, &format!("{status}u16 => {decoder},"));
        if matches!(method, "restore_table" | "restore_namespace_table") {
            let send = "let url = format!(";
            assert_eq!(original.matches(send).count(), 1);
            rewritten = rewritten.replace(
                send,
                "crate::validate_restore_policy(body)?;\n        let url = format!(",
            );
        }
        code.replace_range(start..end, &rewritten);
    }
}

// Progenitor combines the two success responses into an untagged enum.
// Choose the payload by status while preserving its public return type.
fn inject_artifact_replacement_decoding(code: &mut String) {
    let anchor = "    pub async fn replace_artifact_model<'a>(";
    assert_eq!(code.matches(anchor).count(), 1);
    let start = code.find(anchor).unwrap();
    let end = start
        + code[start..]
            .find("\n    }")
            .expect("replacement method end");
    let mut method = code[start..end].to_owned();
    for status in [200, 202] {
        let arm = format!("{status}u16 => ResponseValue::from_response(response).await,");
        assert_eq!(method.matches(&arm).count(), 1);
        method = method.replace(
            &arm,
            &format!("{status}u16 => crate::decode_artifact_replacement(response).await,"),
        );
    }
    // Also cap the typed error arms before Progenitor buffers the body.
    let refusal = "ResponseValue::from_response(response).await?";
    assert_eq!(method.matches(refusal).count(), 5);
    method = method.replace(refusal, "crate::decode_artifact_refusal(response).await?");
    let prepare = "self.pre(&mut request, &info).await?;";
    let receive = "let response = result?;";
    assert_eq!(method.matches(prepare).count(), 1);
    assert_eq!(method.matches(receive).count(), 1);
    method = method
        .replace(
            prepare,
            &format!("{prepare}\n        let original_url = crate::prepare_artifact_replacement(&mut request);"),
        )
        .replace(
            receive,
            &format!("{receive}\n        if response.url() != &original_url {{ return Err(Error::UnexpectedResponse(response)); }}"),
        );
    code.replace_range(start..end, &method);
}

fn inject_mutation_success_decoding(code: &mut String) {
    for method in [
        "create_table",
        "drop_table",
        "update_schema",
        "patch_schema",
        "create_namespace_table",
        "drop_namespace_table",
        "update_namespace_table_schema",
        "patch_namespace_table_schema",
    ] {
        let anchor = format!("    pub async fn {method}<'a>(");
        let start = code.find(&anchor).expect("mutation method must exist");
        let end = code[start + anchor.len()..]
            .find("    pub async fn ")
            .map(|offset| start + anchor.len() + offset)
            .unwrap_or(code.len());
        let original = &code[start..end];
        assert_eq!(original.matches("ResponseValue<ByteStream>").count(), 1);
        assert_eq!(
            original
                .matches("Ok(ResponseValue::stream(response))")
                .count(),
            2
        );
        let (typ, empty) = if method == "drop_table" || method == "drop_namespace_table" {
            ("()", "Some(())")
        } else if method == "create_namespace_table" {
            ("types::TableStatus", "None")
        } else {
            ("types::Table", "None")
        };
        let rewritten = original
            .replace(
                "ResponseValue<ByteStream>",
                &format!("ResponseValue<crate::MutationOutcome<{typ}>>"),
            )
            .replace(
                "Ok(ResponseValue::stream(response))",
                &format!("crate::decode_mutation_response(response, {empty}).await"),
            );
        code.replace_range(start..end, &rewritten);
    }
}

/// Progenitor cannot express Antfly's cross-field OpenAPI extensions. Keep the
/// generated transport ergonomic by validating the one affected operation
/// before reqwest allocates or sends a request. The guarded anchors make a
/// generator-shape change fail during compilation instead of silently dropping
/// client-side validation.
fn inject_create_index_validation(code: &mut String) {
    let method = "    pub async fn create_index<'a>(";
    let method_start = code
        .find(method)
        .expect("generated client must contain create_index");
    assert!(
        code[method_start + method.len()..].find(method).is_none(),
        "generated client must contain exactly one create_index"
    );
    let request_start = code[method_start..]
        .find("        let url = format!(")
        .map(|offset| method_start + offset)
        .expect("generated create_index must build its URL before sending");
    code.insert_str(
        request_start,
        "        crate::validate_create_index_request_relationships(body)\n            .map_err(|error| Error::InvalidRequest(error.to_string()))?;\n",
    );
}

/// Apply the same relationship preflight to index configurations embedded in
/// create-table requests.
fn inject_create_table_validation(code: &mut String) {
    let method = "    pub async fn create_table<'a>(";
    let method_start = code
        .find(method)
        .expect("generated client must contain create_table");
    assert!(
        code[method_start + method.len()..].find(method).is_none(),
        "generated client must contain exactly one create_table"
    );
    let request_start = code[method_start..]
        .find("        let url = format!(")
        .map(|offset| method_start + offset)
        .expect("generated create_table must build its URL before sending");
    code.insert_str(
        request_start,
        "        crate::validate_create_table_request_relationships(body)\n            .map_err(|error| Error::InvalidRequest(error.to_string()))?;\n",
    );
}

/// OpenAPI descriptions document wire payloads and templates, not Rust source.
/// Rustdoc treats bare and unknown-language Markdown fences as Rust doctests,
/// so mark every opening fence as text before Progenitor turns descriptions
/// into doc comments. This keeps crate-owned doctests enabled.
fn mark_openapi_code_fences_as_text(value: &mut serde_yaml::Value) {
    match value {
        serde_yaml::Value::String(text) => {
            let had_trailing_newline = text.ends_with('\n');
            let mut in_fence = false;
            let rewritten = text
                .lines()
                .map(|line| {
                    let trimmed = line.trim_start();
                    if !trimmed.starts_with("```") {
                        return line.to_owned();
                    }
                    if in_fence {
                        in_fence = false;
                        return line.to_owned();
                    }
                    in_fence = true;
                    let indent_len = line.len() - trimmed.len();
                    format!("{}```text", &line[..indent_len])
                })
                .collect::<Vec<_>>()
                .join("\n");
            *text = rewritten;
            if had_trailing_newline {
                text.push('\n');
            }
        }
        serde_yaml::Value::Sequence(values) => {
            for value in values {
                mark_openapi_code_fences_as_text(value);
            }
        }
        serde_yaml::Value::Mapping(mapping) => {
            for value in mapping.values_mut() {
                mark_openapi_code_fences_as_text(value);
            }
        }
        serde_yaml::Value::Tagged(tagged) => mark_openapi_code_fences_as_text(&mut tagged.value),
        _ => {}
    }
}

/// Keep only `application/json` in content maps. Progenitor doesn't support
/// multiple media types per operation. Streaming (SSE, NDJSON) is better
/// handled manually.
fn strip_non_json_media_types(spec: &mut serde_yaml::Value) {
    let json_key = serde_yaml::Value::String("application/json".into());

    if let Some(paths) = spec.get_mut("paths").and_then(|p| p.as_mapping_mut()) {
        for (_path, methods) in paths.iter_mut() {
            if let Some(methods) = methods.as_mapping_mut() {
                for (_method, operation) in methods.iter_mut() {
                    strip_content_map(operation.get_mut("requestBody"), &json_key);

                    if let Some(responses) = operation
                        .get_mut("responses")
                        .and_then(|r| r.as_mapping_mut())
                    {
                        for (_status, resp) in responses.iter_mut() {
                            strip_content_map(Some(resp), &json_key);
                        }
                    }
                }
            }
        }
    }
}

/// Progenitor asserts that all error responses share the same type. Replace
/// any non-Error error response schema with the standard Error $ref.
fn unify_error_response_schemas(spec: &mut serde_yaml::Value) {
    // Progenitor requires every error response on an operation to share one
    // schema. Keep this compatibility envelope private to Rust generation so
    // the public OpenAPI contract retains its precise per-status response
    // types for the other SDKs.
    let create_index_error: serde_yaml::Value = serde_yaml::from_str(
        r#"
type: object
additionalProperties: false
required: [error]
properties:
  error:
    type: string
  code:
    type: string
  message:
    type: string
  retryable:
    type: boolean
  retry_after_ms:
    type: integer
    minimum: 1
"#,
    )
    .unwrap();
    let schemas = spec
        .get_mut("components")
        .and_then(|value| value.get_mut("schemas"))
        .and_then(serde_yaml::Value::as_mapping_mut)
        .expect("OpenAPI components.schemas must be a mapping");
    schemas.insert(
        serde_yaml::Value::String("CreateIndexError".to_owned()),
        create_index_error,
    );
    // Preserve uncertain execution receipts and SQLSTATE by referencing the
    // public spec models, rather than inventing a second receipt envelope.
    schemas.insert(serde_yaml::Value::String("SQLExecutionFailure".into()), serde_yaml::from_str(
        "oneOf:\n  - $ref: '#/components/schemas/SQLDiagnostic'\n  - $ref: '#/components/schemas/SQLResponse'\n"
    ).unwrap());

    if let Some(paths) = spec.get_mut("paths").and_then(|p| p.as_mapping_mut()) {
        for (_path, methods) in paths.iter_mut() {
            if let Some(methods) = methods.as_mapping_mut() {
                for (_method, operation) in methods.iter_mut() {
                    // All changefeed error responses already reference the same
                    // public schema, including the expanded fallback ranges.
                    if operation["responses"]["4XX"]["$ref"].as_str()
                        == Some("#/components/responses/ChangefeedError")
                    {
                        continue;
                    }
                    let error_type = match operation
                        .get("operationId")
                        .and_then(|value| value.as_str())
                    {
                        Some("createIndex") => "CreateIndexError",
                        Some("executeSQL" | "executePreparedSQL") => "SQLExecutionFailure",
                        Some(
                            "openSQLConnection"
                            | "closeSQLConnection"
                            | "prepareSQL"
                            | "closePreparedSQL"
                            | "getSQLCatalogOperation"
                            | "pollSQLNotifications",
                        ) => "SQLDiagnostic",
                        _ => "Error",
                    };
                    let error_schema: serde_yaml::Value = serde_yaml::from_str(&format!(
                        "content:\n  application/json:\n    schema:\n      $ref: '#/components/schemas/{error_type}'\n"
                    ))
                    .unwrap();
                    if let Some(responses) = operation
                        .get_mut("responses")
                        .and_then(|r| r.as_mapping_mut())
                    {
                        for (code, resp) in responses.iter_mut() {
                            let code_str = match code {
                                serde_yaml::Value::Number(n) => n.to_string(),
                                serde_yaml::Value::String(s) => s.clone(),
                                _ => continue,
                            };
                            // Only fix 4xx/5xx responses (not 2xx)
                            if !code_str.starts_with('4') && !code_str.starts_with('5') {
                                continue;
                            }
                            // Resolve both inline responses and response-level
                            // $refs to one error shape. Progenitor cannot emit
                            // an operation with heterogeneous error bodies.
                            let desc = resp.get("description").cloned().unwrap_or_else(|| {
                                serde_yaml::Value::String("Error response".into())
                            });
                            *resp = error_schema.clone();
                            if let Some(mapping) = resp.as_mapping_mut() {
                                mapping
                                    .insert(serde_yaml::Value::String("description".into()), desc);
                            }
                        }
                    }
                }
            }
        }
    }
}

fn strip_content_map(node: Option<&mut serde_yaml::Value>, keep: &serde_yaml::Value) {
    let Some(node) = node else { return };
    let Some(content) = node.get_mut("content").and_then(|c| c.as_mapping_mut()) else {
        return;
    };
    let keys_to_remove: Vec<_> = content.keys().filter(|k| *k != keep).cloned().collect();
    for key in keys_to_remove {
        content.remove(&key);
    }
    // If content map is now empty, remove it entirely so Progenitor
    // treats this as a no-body response.
    if content.is_empty() {
        node.as_mapping_mut()
            .unwrap()
            .remove(&serde_yaml::Value::String("content".into()));
    }
}

/// Preserve heterogeneous JSON success bodies as a typed union. Progenitor
/// requires one body type per operation, but its ResponseValue still retains
/// the actual HTTP status. This adapter changes only Rust's generator input.
fn unify_success_response_schemas(spec: &mut serde_yaml::Value) {
    use serde_yaml::{Mapping, Value};
    let mut unions = Vec::new();
    for methods in spec["paths"].as_mapping_mut().expect("paths").values_mut() {
        let Some(methods) = methods.as_mapping_mut() else {
            continue;
        };
        for operation in methods.values_mut() {
            let Some(id) = operation.get("operationId").and_then(Value::as_str) else {
                continue;
            };
            let mut chars = id.chars();
            let name = format!(
                "{}{}Success",
                chars.next().unwrap().to_uppercase(),
                chars.as_str()
            );
            let Some(responses) = operation
                .get_mut("responses")
                .and_then(Value::as_mapping_mut)
            else {
                continue;
            };
            let is_success = |code: &Value| match code {
                Value::String(s) => s.starts_with('2'),
                Value::Number(n) => n.as_u64().is_some_and(|n| (200..300).contains(&n)),
                _ => false,
            };
            let mut variants = Vec::new();
            for (code, response) in responses.iter() {
                if !is_success(code) {
                    continue;
                }
                if let Some(schema) = response
                    .get("content")
                    .and_then(|v| v.get("application/json"))
                    .and_then(|v| v.get("schema"))
                {
                    if !variants.contains(schema) {
                        variants.push(schema.clone());
                    }
                }
            }
            if variants.len() < 2 {
                continue;
            }
            let mut union = Mapping::new();
            union.insert(Value::String("oneOf".into()), Value::Sequence(variants));
            unions.push((Value::String(name.clone()), Value::Mapping(union)));
            for (code, response) in responses.iter_mut() {
                if !is_success(code) {
                    continue;
                }
                let schema = response
                    .get_mut("content")
                    .and_then(|v| v.get_mut("application/json"))
                    .and_then(|v| v.get_mut("schema"))
                    .expect("heterogeneous success responses must all have JSON bodies");
                let mut reference = Mapping::new();
                reference.insert(
                    Value::String("$ref".into()),
                    Value::String(format!("#/components/schemas/{name}")),
                );
                *schema = Value::Mapping(reference);
            }
        }
    }
    let schemas = spec["components"]["schemas"]
        .as_mapping_mut()
        .expect("schemas");
    for (name, union) in unions {
        assert!(
            !schemas.contains_key(&name),
            "generated success union collides with a public schema"
        );
        schemas.insert(name, union);
    }
}
