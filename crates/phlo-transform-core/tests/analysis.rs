//! Type, column-resolution and lineage tests using a static schema provider.

use std::collections::BTreeSet;

use phlo_transform_core::{
    compile_with_provider, ColumnContract, ColumnInput, ColumnRef, Compilation, DataType,
    ModelContract, ModelId, Nullability, RelationSchema, SchemaColumn, SemanticModel,
    SemanticProject, SourceId, StaticSchemaProvider,
};

fn column(name: &str, data_type: DataType, nullability: Nullability) -> SchemaColumn {
    SchemaColumn {
        name: name.to_string(),
        data_type,
        nullability,
    }
}

fn provider() -> StaticSchemaProvider {
    let mut provider = StaticSchemaProvider::new();
    provider.insert(
        "external.raw_results",
        RelationSchema::new(vec![
            column("experiment_id", DataType::Varchar, Nullability::NotNull),
            column("sample_id", DataType::Varchar, Nullability::NotNull),
            column("signal", DataType::Double, Nullability::Nullable),
        ]),
    );
    provider.insert(
        "external.samples",
        RelationSchema::new(vec![
            column("sample_id", DataType::Varchar, Nullability::NotNull),
            column("volume", DataType::Double, Nullability::Nullable),
        ]),
    );
    provider
}

fn model(name: &str, sql: &str) -> SemanticModel {
    SemanticModel::in_memory(ModelId::parse(name).unwrap(), sql)
}

fn compile(models: Vec<SemanticModel>) -> Compilation {
    let project = SemanticProject::in_memory(models);
    compile_with_provider(&project, &provider())
}

fn id(name: &str) -> ModelId {
    ModelId::parse(name).unwrap()
}

fn column_names(compilation: &Compilation, model: &str) -> Vec<String> {
    compilation
        .model(&id(model))
        .unwrap()
        .schema
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

fn source(parts: &[&str], column: &str) -> ColumnRef {
    ColumnRef::source(
        SourceId::new(parts.iter().map(|part| part.to_string()).collect()).unwrap(),
        column,
    )
}

fn input_names(compilation: &Compilation, model: &str, column_name: &str) -> BTreeSet<String> {
    compilation
        .model(&id(model))
        .unwrap()
        .schema
        .column(column_name)
        .unwrap()
        .inputs
        .iter()
        .map(|input| input.column.display())
        .collect()
}

#[test]
fn expands_star_and_tracks_source_lineage() {
    let compilation = compile(vec![model(
        "assay.raw_results",
        "select * from external.raw_results",
    )]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let raw = compilation.model(&id("assay.raw_results")).unwrap();
    assert!(raw.schema.known);
    assert_eq!(
        column_names(&compilation, "assay.raw_results"),
        vec!["experiment_id", "sample_id", "signal"]
    );
    assert_eq!(
        raw.schema.column("signal").unwrap().data_type,
        DataType::Double
    );
    assert_eq!(
        raw.schema.column("signal").unwrap().inputs,
        vec![ColumnInput::identity(source(
            &["external", "raw_results"],
            "signal"
        ))]
    );
}

#[test]
fn infers_expression_types_and_expression_lineage() {
    let compilation = compile(vec![
        model("assay.raw_results", "select * from external.raw_results"),
        model(
            "assay.results",
            "select r.sample_id, r.signal / s.volume as concentration \
             from assay.raw_results r \
             join external.samples s using (sample_id)",
        ),
    ]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    assert_eq!(
        column_names(&compilation, "assay.results"),
        vec!["sample_id", "concentration"]
    );
    let results = compilation.model(&id("assay.results")).unwrap();
    assert!(results.schema.known);
    assert_eq!(
        results.schema.column("concentration").unwrap().data_type,
        DataType::Double
    );
    assert_eq!(
        input_names(&compilation, "assay.results", "concentration"),
        BTreeSet::from([
            "assay.raw_results.signal".to_string(),
            "external.samples.volume".to_string(),
            // `USING (sample_id)` contributes both join keys indirectly.
            "assay.raw_results.sample_id".to_string(),
            "external.samples.sample_id".to_string(),
        ])
    );
}

#[test]
fn expands_star_through_ctes() {
    let compilation = compile(vec![model(
        "assay.results",
        "with base as (select sample_id, signal from external.raw_results) \
         select * from base",
    )]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        column_names(&compilation, "assay.results"),
        vec!["sample_id", "signal"]
    );
    assert_eq!(
        input_names(&compilation, "assay.results", "signal"),
        BTreeSet::from(["external.raw_results.signal".to_string()])
    );
}

#[test]
fn combines_union_branches() {
    let compilation = compile(vec![model(
        "assay.results",
        "select sample_id from external.raw_results \
         union all select sample_id from external.samples",
    )]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        column_names(&compilation, "assay.results"),
        vec!["sample_id"]
    );
    assert_eq!(
        input_names(&compilation, "assay.results", "sample_id"),
        BTreeSet::from([
            "external.raw_results.sample_id".to_string(),
            "external.samples.sample_id".to_string(),
        ])
    );
}

#[test]
fn infers_case_and_coalesce() {
    let compilation = compile(vec![model(
        "assay.results",
        "select coalesce(volume, 0.0) as v, \
         case when volume is null then 0.0 else volume end as w \
         from external.samples",
    )]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let results = compilation.model(&id("assay.results")).unwrap();
    assert_eq!(
        results.schema.column("v").unwrap().data_type,
        DataType::Double
    );
    assert_eq!(
        results.schema.column("w").unwrap().data_type,
        DataType::Double
    );
}

#[test]
fn unknown_column_is_an_error_when_schemas_are_known() {
    let compilation = compile(vec![model(
        "assay.results",
        "select r.nonexistent from external.raw_results r",
    )]);
    assert!(!compilation.is_ok());
    let codes: Vec<&str> = compilation
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.as_str())
        .collect();
    assert!(codes.contains(&"TYPE001"), "{:?}", compilation.diagnostics);
}

#[test]
fn ambiguous_column_is_an_error() {
    let compilation = compile(vec![model(
        "assay.results",
        "select sample_id from external.raw_results a \
         join external.samples b on a.sample_id = b.sample_id",
    )]);
    assert!(!compilation.is_ok());
    let codes: Vec<&str> = compilation
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.as_str())
        .collect();
    assert!(codes.contains(&"TYPE002"), "{:?}", compilation.diagnostics);
}

#[test]
fn unknown_source_schema_suppresses_false_column_errors() {
    // No provider: the source schema is unknown, so unresolved columns are
    // limitations, not errors.
    let project = SemanticProject::in_memory(vec![model(
        "assay.results",
        "select r.sample_id from external.raw_results r",
    )]);
    let compilation = phlo_transform_core::compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let results = compilation.model(&id("assay.results")).unwrap();
    assert!(!results.schema.known);
    assert!(!results.limitations.is_empty());
}

#[test]
fn key_and_not_null_directives_become_assertions() {
    let mut raw = model("assay.raw_results", "select * from external.raw_results");
    raw.directives.keys = vec!["sample_id".to_string()];
    raw.directives.not_null = vec!["signal".to_string()];
    let compilation = compile(vec![raw]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let model = compilation.model(&id("assay.raw_results")).unwrap();
    let described: BTreeSet<String> = model
        .assertions
        .iter()
        .map(|assertion| assertion.describe())
        .collect();
    assert!(described.contains("unique sample_id"));
    assert!(described.contains("not_null sample_id"));
    assert!(described.contains("not_null signal"));
}

#[test]
fn a_composite_key_asserts_one_composite_unique() {
    // `@key a,b` is one composite key: the pair must be unique, which is
    // not the same as each column being unique alone. Generating
    // per-column uniques fails on legitimately non-unique components.
    let mut raw = model("assay.daily", "select * from external.daily");
    raw.directives.keys = vec!["day".to_string(), "analyte".to_string()];
    let compilation = compile(vec![raw]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let model = compilation.model(&id("assay.daily")).unwrap();
    let described: Vec<String> = model
        .assertions
        .iter()
        .map(|assertion| assertion.describe())
        .collect();
    assert!(
        described.contains(&"unique day, analyte".to_string()),
        "{described:?}"
    );
    assert!(
        !described
            .iter()
            .any(|a| a == "unique day" || a == "unique analyte"),
        "per-column uniques misstate a composite key: {described:?}"
    );
    assert!(described.contains(&"not_null day".to_string()));
    assert!(described.contains(&"not_null analyte".to_string()));
}

#[test]
fn selection_options_are_unaffected_by_analysis() {
    let compilation = compile(vec![
        model("assay.raw_results", "select * from external.raw_results"),
        model("assay.results", "select sample_id from assay.raw_results"),
    ]);
    let selected = phlo_transform_core::Selection::all(&compilation);
    assert_eq!(selected.members.len(), 2);
}

#[test]
fn computes_column_lineage_and_impact() {
    let compilation = compile(vec![
        model("assay.raw_results", "select * from external.raw_results"),
        model(
            "assay.results",
            "select r.sample_id, r.signal / s.volume as concentration \
             from assay.raw_results r \
             join external.samples s using (sample_id)",
        ),
        model("assay.summary", "select concentration from assay.results"),
    ]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let lineage = compilation
        .column_lineage_report(&id("assay.results"), "concentration")
        .expect("lineage");
    assert_eq!(
        lineage.direct,
        vec![
            "assay.raw_results.signal".to_string(),
            "external.samples.volume".to_string(),
        ]
    );
    assert!(
        lineage
            .transitive
            .contains(&"external.raw_results.signal".to_string()),
        "{:?}",
        lineage.transitive
    );

    let model_lineage = compilation
        .model_lineage_report(&id("assay.results"))
        .expect("model lineage");
    assert_eq!(model_lineage.upstream, vec!["assay.raw_results"]);
    assert_eq!(model_lineage.downstream, vec!["assay.summary"]);

    let impact = compilation.impact_report(&ColumnRef::model(id("assay.results"), "concentration"));
    assert_eq!(impact.downstream_models, vec!["assay.summary"]);
    assert_eq!(
        impact.downstream_columns,
        vec!["assay.summary.concentration"]
    );
}

#[test]
fn enforced_contract_violation_is_an_error() {
    let mut model = model("assay.raw_results", "select * from external.raw_results");
    model.contract = Some(ModelContract {
        enforced: true,
        columns: vec![ColumnContract {
            name: "missing".to_string(),
            data_type: None,
            nullable: None,
        }],
        renames: Default::default(),
    });
    let compilation = compile(vec![model]);
    assert!(!compilation.is_ok());
    assert!(compilation
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.code == "TYPE005"));
}

#[test]
fn contract_type_mismatch_is_reported() {
    let mut model = model("assay.raw_results", "select * from external.raw_results");
    model.contract = Some(ModelContract {
        enforced: true,
        columns: vec![ColumnContract {
            name: "signal".to_string(),
            data_type: Some(DataType::Varchar),
            nullable: Some(false),
        }],
        renames: Default::default(),
    });
    let compilation = compile(vec![model]);
    assert!(!compilation.is_ok());
    let messages: Vec<&str> = compilation
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    assert!(messages
        .iter()
        .any(|message| message.contains("contract expects")));
}

#[test]
fn key_directive_generates_runtime_tests() {
    let mut model = model("assay.raw_results", "select * from external.raw_results");
    model.directives.keys = vec!["sample_id".to_string()];
    let compilation = compile(vec![model]);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let generated: Vec<&phlo_transform_core::CompiledTest> = compilation
        .tests
        .iter()
        .filter(|test| test.generated)
        .collect();
    assert_eq!(generated.len(), 2, "expected not_null + unique");
    assert!(generated
        .iter()
        .any(|test| test.compiled_sql.contains("is null")));
    assert!(generated
        .iter()
        .any(|test| test.compiled_sql.contains("having count(*) > 1")));
}

#[test]
fn impact_includes_registered_consumers() {
    let compilation = compile(vec![
        model("assay.raw_results", "select * from external.raw_results"),
        model("assay.results", "select sample_id from assay.raw_results"),
    ]);
    let target = ColumnRef::model(id("assay.results"), "sample_id");
    let mut registry = phlo_transform_core::StaticConsumerRegistry::new();
    registry.insert(&target, vec!["api: assay-results".to_string()]);
    let report = compilation.impact_report_with(&target, &registry);
    assert_eq!(report.consumers, vec!["api: assay-results"]);
}

#[test]
fn names_that_a_query_makes_itself_are_known_columns() {
    let from_raw = "from external.raw_results r";
    for sql in [
        "with a(x) as (select sample_id from external.samples) select x from a".to_string(),
        "select t.x from (select sample_id from external.samples) as t(x)".to_string(),
        "select t.id, nm from (values (1, 'a')) as t(id, nm)".to_string(),
        "select b.s from external.samples as b(s, v)".to_string(),
        format!("select signal as a, a + 1 as b {from_raw}"),
        format!("select sample_id as s, count(*) as n {from_raw} group by s having n > 1"),
        "select sample_id, t.x from external.samples cross join unnest([1, 2]) as t(x)".to_string(),
        "select range from range(5)".to_string(),
        "select sample_id.part, r.sample_id.part as p from external.raw_results r".to_string(),
        "select rowid, sample_id from external.samples".to_string(),
        "select s.volume, l.top from external.samples s, lateral (select max(r.signal) as top \
         from external.raw_results r where r.sample_id = s.sample_id) l"
            .to_string(),
        "select sample_id from external.raw_results natural join external.samples".to_string(),
        "select s.rowid from external.samples s".to_string(),
        "select list_filter([1], x -> x > 0) as l from external.samples".to_string(),
        "select reduce(array[1], 0, (s, x) -> s + x, s -> s) as l from external.samples"
            .to_string(),
        "select filter(array['a'], x -> x is not null and x <> sample_id) as l \
         from external.samples"
            .to_string(),
        "select list_transform([{'a': 1}], lambda x: x.a) as l from external.samples".to_string(),
        // The parameter, not the column of either table.
        "select list_filter([1], lambda sample_id: sample_id > 0) as l \
         from external.samples s join external.raw_results r on true"
            .to_string(),
    ] {
        let compilation = compile(vec![model("assay.m", &sql)]);
        assert!(compilation.is_ok(), "{sql}: {:?}", compilation.diagnostics);
    }
}

#[test]
fn a_misspelt_column_is_still_an_error_next_to_aliases() {
    for sql in [
        "with a(x) as (select sample_id from external.samples) select sample_id from a",
        "select signal as a, b + 1 as c from external.raw_results",
        "select l.x from external.samples s, lateral (select s.nope as x) l",
        "select list_filter([1], x -> y > 0) as l from external.samples",
        "select coalesce(smple_id -> 'a', 'b') as l from external.samples",
        "select t.rowid from external.samples s",
    ] {
        let compilation = compile(vec![model("assay.m", sql)]);
        assert!(!compilation.is_ok(), "{sql}");
    }
}

#[test]
fn a_query_without_select_returns_every_column() {
    let compilation = compile(vec![model("assay.m", "from external.raw_results")]);
    assert_eq!(
        column_names(&compilation, "assay.m"),
        ["experiment_id", "sample_id", "signal"]
    );
}

#[test]
fn star_options_change_the_columns() {
    let names = |options: &str| {
        let sql = format!("select * {options} from external.raw_results");
        column_names(&compile(vec![model("assay.m", &sql)]), "assay.m")
    };
    assert_eq!(names("exclude (signal)"), ["experiment_id", "sample_id"]);
    assert_eq!(names("except (SIGNAL)"), ["experiment_id", "sample_id"]);
    assert_eq!(
        names("rename (signal as reading)"),
        ["experiment_id", "sample_id", "reading"]
    );
    let replaced = compile(vec![model(
        "assay.m",
        "select * replace (cast(signal as varchar) as signal) from external.raw_results",
    )]);
    let schema = &replaced.model(&id("assay.m")).unwrap().schema;
    assert_eq!(
        schema.column("signal").unwrap().data_type,
        DataType::Varchar
    );
}

#[test]
fn an_outer_join_leaves_open_whether_the_other_side_is_null() {
    let nullability = |join: &str| {
        let sql = format!(
            "select r.sample_id as kept, s.sample_id as other from external.raw_results r \
             {join} external.samples s on r.sample_id = s.sample_id"
        );
        let compilation = compile(vec![model("assay.m", &sql)]);
        let schema = compilation.model(&id("assay.m")).unwrap().schema.clone();
        ["kept", "other"].map(|name| schema.column(name).unwrap().nullability)
    };
    use Nullability::{NotNull, Unknown};
    assert_eq!(nullability("join"), [NotNull, NotNull]);
    assert_eq!(nullability("left join"), [NotNull, Unknown]);
    assert_eq!(nullability("right join"), [Unknown, NotNull]);
    assert_eq!(nullability("full join"), [Unknown, Unknown]);
}

#[test]
fn infers_types_as_the_engines_do() {
    let compilation = compile(vec![model(
        "assay.m",
        "select 1.5 as d, 1.5 + signal as mixed, sum(cast(signal as integer)) as total, \
         date '2026-01-02' - date '2026-01-01' as days, 1 / 2 as half, sum('2') as words \
         from external.raw_results group by signal",
    )]);
    let schema = &compilation.model(&id("assay.m")).unwrap().schema;
    let data_type = |name: &str| schema.column(name).unwrap().data_type.clone();
    assert_eq!(data_type("d"), DataType::Decimal);
    assert_eq!(data_type("mixed"), DataType::Double);
    assert_eq!(data_type("total"), DataType::BigInt);
    assert_eq!(data_type("days"), DataType::Unknown);
    assert_eq!(data_type("half"), DataType::Unknown);
    assert_eq!(data_type("words"), DataType::Unknown);
}
