use super::{
    ParserConfig, db_parser::ProtoParser, infer_sql_type, lexer::Lexer, to_plural, to_snake_case,
};
use crate::ast::ProtoSchema;

/// Test helper: parse a proto source string into the same `Vec<ProtoSchema>`
/// the public `parse_file_report` returns, without needing a temp file.
fn parse_str(source: &str) -> Vec<ProtoSchema> {
    let cfg = ParserConfig::default();
    let tokens = Lexer::new(source.as_bytes(), "<test>".to_string())
        .tokenize()
        .expect("lex test source");
    ProtoParser::new(tokens, "<test>".to_string(), &cfg)
        .parse_report()
        .expect("parse test source")
        .schemas
}

#[test]
fn to_snake_case_converts_pascal_and_camel() {
    assert_eq!(to_snake_case("UserId"), "user_id");
    assert_eq!(to_snake_case("TOTPEnabled"), "totp_enabled");
    assert_eq!(to_snake_case("fullName"), "full_name");
}

#[test]
fn to_plural_inflects_common_endings() {
    assert_eq!(to_plural("user"), "users");
    assert_eq!(to_plural("company"), "companies");
    assert_eq!(to_plural("status"), "status");
}

#[test]
fn infer_sql_type_maps_proto_primitives() {
    assert_eq!(infer_sql_type("string"), "TEXT");
    assert_eq!(infer_sql_type("google.protobuf.Timestamp"), "TIMESTAMPTZ");
    assert_eq!(infer_sql_type("map"), "JSONB");
}

// ── NW-universal: language file-option parsing ─────────────────────────────
//
// Pre-NW-universal the parser only recognised `php_namespace`,
// `php_class_prefix`, `php_metadata_namespace`. Every other protoc
// language option (Java, C#, Go, Ruby, etc.) was silently dropped.
// These tests pin the new universal-options contract.

const MULTI_LANG_PROTO: &str = r#"
package acme.billing.v1;

option php_namespace = "Acme\\Billing\\V1";
option java_package = "com.acme.billing.v1";
option csharp_namespace = "Acme.Billing.V1";
option go_package = "github.com/acme/billing/v1;billingv1";
option ruby_package = "Acme::Billing::V1";
option swift_prefix = "AB";
option objc_class_prefix = "ACME";
option scala_package = "com.acme.billing.v1";
option rust_namespace = "acme::billing::v1";
option ts_namespace = "acme.billing.v1";

message Customer {
  option (table) = {
    table_name: "customers"
    schema_name: "billing"
    migration_order: 1
  };
  string id = 1;
}
"#;

#[test]
fn parser_captures_all_known_language_options() {
    let schemas = parse_str(MULTI_LANG_PROTO);
    assert_eq!(schemas.len(), 1);
    let s = &schemas[0];
    // Legacy PHP fields stay populated (back-compat for build.rs);
    // the lexer unescapes `\\` → `\` and strips surrounding quotes.
    assert_eq!(s.php_namespace, "Acme\\Billing\\V1");
    // Universal map carries every recognised language option, also
    // with quotes stripped and escapes resolved.
    assert_eq!(
        s.language_option("java_package").unwrap(),
        "com.acme.billing.v1"
    );
    assert_eq!(
        s.language_option("csharp_namespace").unwrap(),
        "Acme.Billing.V1"
    );
    assert_eq!(
        s.language_option("go_package").unwrap(),
        "github.com/acme/billing/v1;billingv1"
    );
    assert_eq!(
        s.language_option("ruby_package").unwrap(),
        "Acme::Billing::V1"
    );
    assert_eq!(s.language_option("swift_prefix").unwrap(), "AB");
    assert_eq!(s.language_option("objc_class_prefix").unwrap(), "ACME");
    assert_eq!(
        s.language_option("scala_package").unwrap(),
        "com.acme.billing.v1"
    );
    assert_eq!(
        s.language_option("rust_namespace").unwrap(),
        "acme::billing::v1"
    );
    assert_eq!(
        s.language_option("ts_namespace").unwrap(),
        "acme.billing.v1"
    );
}

#[test]
fn parser_ignores_unknown_options_silently() {
    // An option that isn't in KNOWN_LANGUAGE_FILE_OPTIONS shouldn't
    // land in the universal map (lint warning is the orthogonal path).
    let src = r#"
package x;
option some_random_option = "value";
message M {
  option (table) = { table_name: "m" schema_name: "x" migration_order: 1 };
  string id = 1;
}
"#;
    let schemas = parse_str(src);
    assert!(
        !schemas[0]
            .language_options
            .contains_key("some_random_option")
    );
}

#[test]
fn namespace_for_handles_canonical_language_aliases() {
    let schemas = parse_str(MULTI_LANG_PROTO);
    let s = &schemas[0];
    // "kotlin" reuses java_package (Kotlin shares Java's namespace
    // option per the protoc spec).
    assert!(s.namespace_for("kotlin").is_some());
    assert_eq!(s.namespace_for("java"), s.namespace_for("kotlin"));
    // ".net" / "dotnet" / "cs" all alias csharp.
    assert_eq!(s.namespace_for("csharp"), s.namespace_for("dotnet"));
    assert_eq!(s.namespace_for("csharp"), s.namespace_for(".net"));
    // python falls back to the proto package.
    assert_eq!(s.namespace_for("python"), Some("acme.billing.v1"));
}

#[test]
fn fully_qualified_name_applies_per_language_separator() {
    let schemas = parse_str(MULTI_LANG_PROTO);
    let s = &schemas[0];
    // Java uses `.` joining package + message.
    assert_eq!(
        s.fully_qualified_name("java", "Customer"),
        "com.acme.billing.v1.Customer"
    );
    // C# uses `.` joining.
    assert_eq!(
        s.fully_qualified_name("csharp", "Customer"),
        "Acme.Billing.V1.Customer"
    );
    // Ruby uses `::` joining.
    assert_eq!(
        s.fully_qualified_name("ruby", "Customer"),
        "Acme::Billing::V1::Customer"
    );
    // Rust uses `::` joining.
    assert_eq!(
        s.fully_qualified_name("rust", "Customer"),
        "acme::billing::v1::Customer"
    );
    // Objective-C uses no separator (prefix-as-class-prefix).
    assert_eq!(s.fully_qualified_name("objc", "Customer"), "ACMECustomer");
    // Swift uses no separator (prefix-as-class-prefix).
    assert_eq!(s.fully_qualified_name("swift", "Customer"), "ABCustomer");
}

#[test]
fn declared_languages_lists_every_recognised_language() {
    let schemas = parse_str(MULTI_LANG_PROTO);
    let s = &schemas[0];
    let langs = s.declared_languages();
    // Order is determined by BTreeMap key iteration; assert presence,
    // not order.
    for expected in [
        "csharp", "go", "java", "objc", "php", "ruby", "rust", "scala", "swift", "ts",
    ] {
        assert!(langs.contains(&expected), "missing language: {expected}");
    }
}

// ── NW-universal: `reserved` field number / name parsing ──────────────────
//
// Pre-NW-universal the db_parser skipped `reserved` blocks entirely,
// so the manifest had no way to refuse a NEW field that happened to
// reuse a number or name marked reserved in the old proto. protoc's
// compile-time `reserved` check only fires within the SAME .proto
// file at compile time — UDB's diff path needs it across manifest
// versions.

#[test]
fn parser_captures_reserved_field_numbers_and_names() {
    let src = r#"
package acme.billing.v1;
message Customer {
  option (table) = { table_name: "customers" schema_name: "billing" migration_order: 1 };
  reserved 3, 5 to 10, 99 to max;
  reserved "old_email", "deprecated_phone";
  string id = 1;
}
"#;
    let schemas = parse_str(src);
    let s = &schemas[0];

    // Single numbers + ranges + to-max all land as ranges.
    assert_eq!(s.reserved_numbers.len(), 3);
    assert_eq!(s.reserved_numbers[0].start, 3);
    assert_eq!(s.reserved_numbers[0].end, 3);
    assert_eq!(s.reserved_numbers[1].start, 5);
    assert_eq!(s.reserved_numbers[1].end, 10);
    assert_eq!(s.reserved_numbers[2].start, 99);
    assert_eq!(s.reserved_numbers[2].end, i32::MAX);

    // Quoted reserved names with quotes stripped.
    assert_eq!(s.reserved_names, vec!["old_email", "deprecated_phone"]);
}

#[test]
fn parser_handles_proto_without_reserved() {
    // Regression guard: schemas without `reserved` blocks still
    // parse cleanly.
    let src = r#"
package x;
message M {
  option (table) = { table_name: "m" schema_name: "x" migration_order: 1 };
  string id = 1;
}
"#;
    let schemas = parse_str(src);
    assert!(schemas[0].reserved_numbers.is_empty());
    assert!(schemas[0].reserved_names.is_empty());
}

// ── map<K, V> key/value typing ─────────────────────────────────────────────
//
// The lexer previously discarded the `<...>` of a map type, so the parser only
// saw `map` and recorded nothing about K/V. These pin the new behavior across
// spacing, dotted value types, and the `map`-as-field-name edge case.

#[test]
fn parser_captures_map_key_value_types() {
    let src = r#"
package x;
message M {
  option (table) = { table_name: "m" schema_name: "x" migration_order: 1 };
  string id = 1;
  map<string, int32> attributes = 2;
  map<string,string> labels = 3;
  map<int64, foo.Bar> refs = 4;
  map <string, bool> flags = 5;
  string map = 6;
}
"#;
    let schemas = parse_str(src);
    let cols = &schemas[0].columns;
    let by = |name: &str| {
        cols.iter()
            .find(|c| c.field_name == name)
            .unwrap_or_else(|| panic!("missing field {name}"))
    };

    let attrs = by("attributes");
    assert_eq!(attrs.proto_type, "map<string,int32>");
    assert_eq!(attrs.sql_type, "JSONB");
    assert_eq!(attrs.map_key_type, "string");
    assert_eq!(attrs.map_value_type, "int32");

    // No spaces inside the generic.
    let labels = by("labels");
    assert_eq!(labels.map_key_type, "string");
    assert_eq!(labels.map_value_type, "string");
    assert_eq!(labels.sql_type, "JSONB");

    // Dotted value type — split on the first top-level comma only.
    let refs = by("refs");
    assert_eq!(refs.map_key_type, "int64");
    assert_eq!(refs.map_value_type, "foo.Bar");
    assert_eq!(refs.sql_type, "JSONB");

    // Whitespace before `<` is tolerated.
    let flags = by("flags");
    assert_eq!(flags.proto_type, "map<string,bool>");
    assert_eq!(flags.map_value_type, "bool");

    // EDGE: a field literally named `map` must NOT be treated as a map type.
    let map_field = by("map");
    assert_eq!(map_field.proto_type, "string");
    assert!(map_field.map_key_type.is_empty());
    assert!(map_field.map_value_type.is_empty());
}

#[test]
fn infer_sql_type_handles_map_generics() {
    assert_eq!(infer_sql_type("map<string,int32>"), "JSONB");
    // Dotted value type must not confuse the dot-split.
    assert_eq!(infer_sql_type("map<int64,foo.Bar>"), "JSONB");
    assert_eq!(infer_sql_type("map"), "JSONB");
}

// ── Nested enum capture ────────────────────────────────────────────────────
//
// Nested enums were previously skipped wholesale. They're now captured (name +
// values) for codegen/metadata, while nested messages remain skipped.

#[test]
fn parser_captures_nested_enums() {
    let src = r#"
package x;
message Order {
  option (table) = { table_name: "orders" schema_name: "x" migration_order: 1 };
  enum Status {
    option allow_alias = true;
    reserved 7;
    STATUS_UNSPECIFIED = 0;
    ACTIVE = 1;
    INACTIVE = 2 [deprecated = true];
  }
  message Nested { string inner = 1; }
  string id = 1;
  Status status = 2;
}
"#;
    let schemas = parse_str(src);
    let s = &schemas[0];

    assert_eq!(s.nested_enums.len(), 1, "exactly one nested enum");
    let e = &s.nested_enums[0];
    assert_eq!(e.name, "Status");
    // Enum-level `option`/`reserved` lines and per-value `[...]` options are
    // skipped; only NAME = NUMBER entries are captured, in declaration order.
    let vals: Vec<(&str, i32)> = e
        .values
        .iter()
        .map(|v| (v.name.as_str(), v.number))
        .collect();
    assert_eq!(
        vals,
        vec![("STATUS_UNSPECIFIED", 0), ("ACTIVE", 1), ("INACTIVE", 2)]
    );

    // The nested MESSAGE is still skipped — its `inner` field must not leak in
    // as a column of Order — and the real table columns survive intact.
    assert!(s.columns.iter().any(|c| c.field_name == "id"));
    assert!(s.columns.iter().any(|c| c.field_name == "status"));
    assert!(
        !s.columns.iter().any(|c| c.field_name == "inner"),
        "nested message field must not leak into the table"
    );
}

#[test]
fn parser_without_nested_enums_is_empty() {
    let src = r#"
package x;
message M {
  option (table) = { table_name: "m" schema_name: "x" migration_order: 1 };
  string id = 1;
}
"#;
    assert!(parse_str(src)[0].nested_enums.is_empty());
}

// FILE-level enums (the standard consumer layout: `enum` beside the message,
// not nested in it) were silently skipped by the top-level block matcher, so
// typed codegen had no values to resolve an enum-typed column against — the
// generated write then emitted the raw Go enum. They land on the ParseReport,
// NOT on ProtoSchema, so per-message checksums are unchanged.
#[test]
fn parser_captures_file_level_enums_on_the_report() {
    let src = r#"
// enum BEFORE the package statement exercises report-time package attachment.
enum OrderStatus {
  ORDER_STATUS_UNSPECIFIED = 0;
  ORDER_STATUS_ACTIVE = 1;
  ORDER_STATUS_CLOSED = 2;
}
package acme.order.v1;
message Order {
  option (table) = { table_name: "orders" schema_name: "acme" migration_order: 1 };
  string id = 1;
  OrderStatus status = 2;
}
enum Priority {
  PRIORITY_UNSPECIFIED = 0;
  PRIORITY_HIGH = 1;
}
"#;
    let cfg = ParserConfig::default();
    let tokens = Lexer::new(src.as_bytes(), "<test>".to_string())
        .tokenize()
        .expect("lex test source");
    let report = ProtoParser::new(tokens, "<test>".to_string(), &cfg)
        .parse_report()
        .expect("parse test source");
    assert_eq!(report.file_enums.len(), 2, "both file-level enums captured");
    let status = &report.file_enums[0];
    assert_eq!(status.proto_package, "acme.order.v1");
    assert_eq!(status.enum_def.name, "OrderStatus");
    let names: Vec<&str> = status
        .enum_def
        .values
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "ORDER_STATUS_UNSPECIFIED",
            "ORDER_STATUS_ACTIVE",
            "ORDER_STATUS_CLOSED"
        ]
    );
    assert_eq!(report.file_enums[1].enum_def.name, "Priority");
    // The message schema itself is untouched (checksum stability).
    assert!(report.schemas[0].nested_enums.is_empty());
}

#[test]
fn schema_without_language_options_returns_none_namespace() {
    let src = r#"
package x;
message M {
  option (table) = { table_name: "m" schema_name: "x" migration_order: 1 };
  string id = 1;
}
"#;
    let schemas = parse_str(src);
    let s = &schemas[0];
    assert_eq!(s.namespace_for("java"), None);
    assert_eq!(s.namespace_for("csharp"), None);
    // python still falls back to proto_package.
    assert_eq!(s.namespace_for("python"), Some("x"));
    // FQN without namespace == bare message name.
    assert_eq!(s.fully_qualified_name("java", "M"), "M");
    assert_eq!(s.fully_qualified_name("objc", "M"), "M");
}

fn parse_result(source: &str) -> Result<Vec<ProtoSchema>, String> {
    let cfg = ParserConfig::default();
    let tokens = Lexer::new(source.as_bytes(), "<test>".to_string())
        .tokenize()
        .expect("lex test source");
    ProtoParser::new(tokens, "<test>".to_string(), &cfg)
        .parse_report()
        .map(|report| report.schemas)
        .map_err(|err| err.to_string())
}

fn one_column(annotation: &str) -> crate::ast::ProtoColumn {
    let source = format!(
        r#"package x;
message M {{
  option (udb.core.common.v1.pg_table) = {{ table_name: "m" schema_name: "x" is_table: true }};
  string secret = 1 [{annotation}];
}}
"#
    );
    parse_str(&source)
        .remove(0)
        .columns
        .into_iter()
        .find(|column| column.column_name == "secret")
        .expect("the column")
}

#[test]
fn column_security_applies_every_field_of_its_proto_message() {
    let column = one_column(
        r#"(udb.core.common.v1.column_security) = { is_pii: true is_encrypted: true is_blind_index: true mask_in_logs: true data_class: "PHI" consent_required: true retention_days: 30 }"#,
    );
    assert!(column.security.is_pii);
    assert!(column.security.is_encrypted);
    assert!(column.security.is_blind_index);
    assert!(column.security.mask_in_logs);
    assert_eq!(column.security.data_class, "PHI");
    assert!(column.security.consent_required);
    assert_eq!(column.security.retention_days, 30);
}

#[test]
fn a_sensitive_classification_masks_the_column_unless_it_is_declared_public() {
    for class in [
        "CREDENTIAL",
        "TOKEN",
        "KEY",
        "PRIVATE_KEY",
        "BIOMETRIC",
        "IDENTITY",
        "PII",
    ] {
        let column = one_column(&format!(
            "(udb.core.common.v1.db_column_security) = {{ secret_classification: SECRET_CLASSIFICATION_{class} }}"
        ));
        assert!(column.security.mask_in_logs, "{class} reaches a client");
    }
    let public = one_column(
        "(udb.core.common.v1.db_column_security) = { secret_classification: SECRET_CLASSIFICATION_PII output_view: OUTPUT_VIEW_PUBLIC }",
    );
    assert!(!public.security.mask_in_logs);
    let internal = one_column(
        "(udb.core.common.v1.db_column_security) = { secret_classification: SECRET_CLASSIFICATION_INTERNAL }",
    );
    assert!(!internal.security.mask_in_logs);
}

#[test]
fn a_column_security_block_names_the_tenant_and_project_column() {
    let tenant = one_column("(udb.core.common.v1.db_column_security) = { tenant_field: true }");
    assert!(tenant.is_tenant);
    let project = one_column("(udb.core.common.v1.db_column_security) = { project_field: true }");
    assert!(project.is_project);
}

#[test]
fn a_key_a_udb_option_does_not_have_is_refused() {
    for (annotation, key) in [
        (
            "(udb.core.common.v1.column_security) = { is_pi: true }",
            "is_pi",
        ),
        (
            "(udb.core.common.v1.pg_column) = { not_nul: true }",
            "not_nul",
        ),
        ("(udb.core.common.v1.pg_column).not_nul = true", "not_nul"),
    ] {
        let source = format!(
            r#"package x;
message M {{
  option (udb.core.common.v1.pg_table) = {{ table_name: "m" schema_name: "x" is_table: true }};
  string secret = 1 [{annotation}];
}}
"#
        );
        let refused = parse_result(&source).expect_err(annotation);
        assert!(refused.contains(key), "{refused}");
        assert!(refused.contains("it accepts"), "{refused}");
    }
    let refused = parse_result(
        r#"package x;
message M {
  option (udb.core.common.v1.pg_table) = { table_nam: "m" schema_name: "x" is_table: true };
  string id = 1;
}
"#,
    )
    .expect_err("a table option");
    assert!(refused.contains("table_nam"), "{refused}");
}

#[test]
fn an_option_of_another_namespace_keeps_its_own_keys() {
    parse_result(
        r#"package x;
message M {
  option (udb.core.common.v1.pg_table) = { table_name: "m" schema_name: "x" is_table: true };
  string id = 1 [(gorm.field.column) = { serializer: "json" }];
}
"#,
    )
    .expect("not a UDB option");
}

#[test]
fn a_data_store_keeps_the_entries_of_its_options_map() {
    let schemas = parse_str(
        r#"package x;
message M {
  option (udb.core.common.v1.pg_table) = { table_name: "m" schema_name: "x" is_table: true };
  option (udb.core.common.v1.data_store) = {
    store_kind: "search" backend: "opensearch" fts_config: "english"
    options: { key: "shards" value: "3" }
    options: { key: "replicas" value: "2" }
  };
  string id = 1;
}
"#,
    );
    let options = &schemas[0].generic_stores[0].options;
    for (key, value) in [
        ("shards", "3"),
        ("replicas", "2"),
        ("fts_config", "english"),
    ] {
        assert!(
            options
                .iter()
                .any(|option| option.key == key && option.value == value),
            "{key} is lost: {options:?}"
        );
    }
}

/// `projection_filter` on a typed store or a data_store reaches the projection
/// in canonical form (physical columns); a bad filter fails the catalog with an
/// error naming the entity, the store and the problem.
#[test]
fn projection_filter_reaches_the_projection_canonical_and_bad_ones_fail_the_build() {
    let manifest = |filter: &str| {
        let source = format!(
            r#"package acme.terms.v1;
message Concept {{
  option (udb.core.common.v1.pg_table) = {{ table_name: "concepts" schema_name: "terms" is_table: true }};
  option (udb.core.common.v1.vector_store) = {{
    backend: VECTOR_BACKEND_QDRANT collection_name: "concepts_vec" dimension: 4
    projection_filter: "{filter}" payload_fields: "id, state"
  }};
  option (udb.core.common.v1.data_store) = {{
    store_kind: "document" backend: "mongodb" resource_name: "concepts_doc"
    projection_filter: "{filter}"
  }};
  string id = 1 [(udb.core.common.v1.pg_column) = {{ primary_key: true }}];
  string state = 2;
  int64 to_seq = 3;
}}
"#
        );
        crate::generation::CatalogManifest::from_schemas(&parse_str(&source))
            .expect("build the catalog")
    };

    let good = manifest("STATE = 'PUBLISHED' and TO_SEQ is null");
    assert!(
        good.validation_errors.is_empty(),
        "{:?}",
        good.validation_errors
    );
    for resource in ["concepts_vec", "concepts_doc"] {
        let projection = good
            .projections
            .iter()
            .find(|projection| projection.resource_name == resource)
            .unwrap_or_else(|| panic!("{resource} projection"));
        assert!(
            projection
                .options
                .iter()
                .any(|option| option.key == "projection_filter"
                    && option.value == "state = 'PUBLISHED' AND to_seq IS NULL"),
            "{resource}: {:?}",
            projection.options
        );
        // The typed vector store names its payload like a data_store does.
        assert_eq!(
            projection
                .options
                .iter()
                .any(|option| option.key == "payload_fields" && option.value == "id, state"),
            resource == "concepts_vec",
            "{resource}: {:?}",
            projection.options
        );
    }

    let bad = manifest("status = 'PUBLISHED'");
    for resource in ["concepts_vec", "concepts_doc"] {
        assert!(
            bad.validation_errors
                .iter()
                .any(|error| error.contains("Concept")
                    && error.contains(resource)
                    && error.contains("'status' is not a column of terms.concepts")),
            "{resource}: {:?}",
            bad.validation_errors
        );
    }
    let mistyped = manifest("to_seq = 'one'");
    assert!(
        mistyped
            .validation_errors
            .iter()
            .any(|error| error.contains("compared with a text literal")),
        "{:?}",
        mistyped.validation_errors
    );
}

/// Every proto this repository ships still parses under the refusal.
#[test]
fn every_shipped_proto_uses_only_keys_its_options_have() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "proto") {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    walk(&root.join("proto"), &mut files);
    walk(&root.join("examples"), &mut files);
    assert!(files.len() > 50, "the protos were not found");
    let mut refused = Vec::new();
    for file in files {
        if let Err(err) = super::parse_file_report(&file, &ParserConfig::default())
            && err.to_string().contains("unknown_udb_option_key")
        {
            refused.push(err.to_string());
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}

#[test]
fn protection_on_a_project_column_option_takes_effect() {
    let schemas = parse_str(
        r#"package myapp.v1;
message Invoice {
  option (myapp.v1.table) = { table_name: "invoices" schema_name: "billing" is_table: true };
  string email = 1 [(myapp.v1.column) = { column_name: "email" pii_kind: PII_KIND_EMAIL encrypt: true }];
  string name = 2 [(myapp.v1.column) = { column_name: "name" mask_in_logs: true }];
  string note = 3 [(myapp.v1.column) = { column_name: "note" pii_kind: PII_KIND_UNSPECIFIED }];
  string own = 4 [(myapp.v1.column) = { column_name: "own" my_own_field: 1 }];
}
"#,
    );
    let column = |name: &str| {
        schemas[0]
            .columns
            .iter()
            .find(|column| column.column_name == name)
            .expect("the column")
    };
    assert!(column("email").security.is_pii);
    assert_eq!(column("email").security.data_class, "PII_KIND_EMAIL");
    assert!(column("email").encrypted);
    assert!(column("name").security.mask_in_logs);
    assert!(!column("note").security.is_pii, "the enum's zero value");
    assert!(!column("own").security.is_pii);
}

/// A Windows path (`proto\acme\...`) is recorded with forward slashes at the
/// parser, so every artifact built from the schema (manifest `source_file`, the
/// `-- UDB:source_proto=` header, diagnostics, the schema checksum) is the same
/// on every platform.
#[test]
fn parsed_source_paths_use_forward_slashes() {
    let source = br#"package myapp.v1;
message Invoice {
  option (myapp.v1.table) = { table_name: "invoices" schema_name: "billing" is_table: true };
  string email = 1;
}
"#;
    let windows_path = "proto\\myapp\\billing\\v1\\invoice.proto";
    let report = super::parse_proto_source(source, windows_path, &ParserConfig::default())
        .expect("parse test source");
    assert!(!report.schemas.is_empty());
    for schema in &report.schemas {
        assert_eq!(schema.file, "proto/myapp/billing/v1/invoice.proto");
    }
    let ast = super::parse_ast_source(source, windows_path).expect("parse test ast");
    assert_eq!(ast.file, "proto/myapp/billing/v1/invoice.proto");
}

/// The proto root's spelling and location never reach a manifest: the same
/// protos give the same source paths, checksums and serialized catalog.
#[test]
fn the_proto_root_spelling_does_not_change_the_manifest() {
    let base = std::env::temp_dir().join(format!("udb_proto_root_{}", uuid::Uuid::new_v4()));
    let source = br#"package myapp.v1;
message Invoice {
  option (myapp.v1.table) = { table_name: "invoices" schema_name: "billing" is_table: true };
  string email = 1;
}
"#;
    for root in ["proto", "elsewhere/schemas"] {
        let dir = base.join(root).join("myapp").join("billing");
        std::fs::create_dir_all(&dir).expect("create proto tree");
        std::fs::write(dir.join("invoice.proto"), source).expect("write proto");
    }
    let build = |root: std::path::PathBuf| {
        let schemas = super::parse_directory(root, &ParserConfig::default()).expect("parse tree");
        let manifest =
            crate::generation::CatalogManifest::from_schemas(&schemas).expect("build manifest");
        (
            crate::schema_checksum(&schemas).expect("schema checksum"),
            manifest,
        )
    };
    let plain = build(base.join("proto"));
    let dotted = build(base.join("elsewhere").join("..").join("proto"));
    let moved = build(base.join("elsewhere").join("schemas"));
    let _ = std::fs::remove_dir_all(&base);

    assert_eq!(plain.1.tables[0].source_file, "myapp/billing/invoice.proto");
    assert_eq!(plain, dotted);
    assert_eq!(plain, moved);
}
