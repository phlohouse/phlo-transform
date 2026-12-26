//! Integration tests over fixture workspaces.
//!
//! Tests run with the crate root as the working directory, so fixtures are
//! referenced relative to the workspace. This keeps reported paths stable for
//! snapshot tests.

use std::path::PathBuf;

use phlo_transform_core::{compile, load_project, Dependency, IdentityError, ModelId, Severity};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from("../../fixtures").join(name)
}

fn compile_fixture(name: &str) -> phlo_transform_core::Compilation {
    let project = load_project(&fixture(name)).expect("workspace should load");
    compile(&project)
}

fn model_names(compilation: &phlo_transform_core::Compilation) -> Vec<String> {
    compilation
        .models
        .iter()
        .map(|model| model.id.logical_name())
        .collect()
}

fn dependency_names(compilation: &phlo_transform_core::Compilation, model: &str) -> Vec<String> {
    let id = ModelId::parse(model).unwrap();
    compilation
        .dependencies(&id)
        .into_iter()
        .map(|dependency| match dependency {
            Dependency::Model(id) => id.logical_name(),
            Dependency::Source(id) => id.logical_name(),
        })
        .collect()
}

fn codes(compilation: &phlo_transform_core::Compilation) -> Vec<String> {
    compilation
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.clone())
        .collect()
}

#[test]
fn discovers_multi_root_workspace_without_ref() {
    let compilation = compile_fixture("basic-multi-root");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.raw", "assay.results", "reporting.monthly"]
    );
    assert_eq!(
        dependency_names(&compilation, "assay.raw"),
        vec!["external.raw_assay_results"]
    );
    assert_eq!(
        dependency_names(&compilation, "assay.results"),
        vec!["assay.raw"]
    );
    assert_eq!(
        dependency_names(&compilation, "reporting.monthly"),
        vec!["assay.results"]
    );
}

#[test]
fn topological_order_follows_discovered_edges() {
    let compilation = compile_fixture("basic-multi-root");
    let order: Vec<String> = compilation
        .build_order()
        .into_iter()
        .map(|id| id.logical_name())
        .collect();
    assert_eq!(
        order,
        vec!["assay.raw", "assay.results", "reporting.monthly"]
    );
}

#[test]
fn global_and_workflow_roots_share_one_graph() {
    let compilation = compile_fixture("global-and-workflow");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.raw", "assay.results", "shared.dimensions.date"]
    );
    assert_eq!(
        dependency_names(&compilation, "assay.results"),
        vec!["assay.raw", "shared.dimensions.date"]
    );
}

#[test]
fn global_transforms_root_derives_first_segment_namespace() {
    let compilation = compile_fixture("global-only");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.results", "shared.reference.sites"]
    );
    assert_eq!(
        dependency_names(&compilation, "assay.results"),
        vec!["shared.reference.sites"]
    );
}

#[test]
fn cross_workflow_references_are_ordinary_edges() {
    let compilation = compile_fixture("cross-workflow");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        dependency_names(&compilation, "analytics.monthly"),
        vec!["manufacturing.batches"]
    );
}

#[test]
fn configured_custom_roots_and_excludes_are_honoured() {
    let compilation = compile_fixture("custom-roots");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.raw", "assay.results"]
    );
    // The excluded file must not appear anywhere in the graph.
    assert!(compilation
        .sources()
        .iter()
        .all(|source| !source.logical_name().contains("should_not_be_discovered")));
}

#[test]
fn pinned_id_overrides_physical_location() {
    let compilation = compile_fixture("pinned-id");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.raw", "assay.results"]
    );
    assert_eq!(
        dependency_names(&compilation, "assay.results"),
        vec!["assay.raw"]
    );
}

#[test]
fn aliases_and_nested_queries_do_not_create_false_dependencies() {
    let aliases = compile_fixture("aliases");
    assert!(aliases.is_ok(), "{:?}", aliases.diagnostics);
    assert_eq!(
        dependency_names(&aliases, "assay.results"),
        vec!["external.results", "external.samples"]
    );

    let nested = compile_fixture("nested-queries");
    assert!(nested.is_ok(), "{:?}", nested.diagnostics);
    assert_eq!(
        dependency_names(&nested, "assay.results"),
        vec!["external.inner_results", "external.lookup"]
    );
}

#[test]
fn cte_shadowing_a_workspace_model_is_not_a_dependency() {
    let compilation = compile_fixture("cte-shadowing");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        dependency_names(&compilation, "assay.results"),
        vec!["external.local_raw"]
    );
}

#[test]
fn ambiguous_relation_fails_with_candidates() {
    let compilation = compile_fixture("ambiguous");
    assert!(!compilation.is_ok());
    let diagnostic = compilation
        .diagnostics
        .iter()
        .find(|diagnostic| diagnostic.code == "RESOLUTION001")
        .expect("ambiguity diagnostic");
    assert!(diagnostic.message.contains("ambiguous relation `results`"));
    assert_eq!(diagnostic.labels.len(), 2);
}

#[test]
fn cycles_fail_with_concrete_paths() {
    for (name, expected_len) in [("cycle-two", 3), ("cycle-three", 4)] {
        let compilation = compile_fixture(name);
        assert!(!compilation.is_ok(), "{name} should fail");
        let diagnostic = compilation
            .diagnostics
            .iter()
            .find(|diagnostic| diagnostic.code == "GRAPH001")
            .unwrap_or_else(|| panic!("{name} missing cycle diagnostic"));
        let cycle = &diagnostic.labels[0];
        let nodes: Vec<&str> = cycle.split(" -> ").collect();
        assert_eq!(nodes.len(), expected_len, "{name}: {cycle}");
        assert_eq!(nodes.first(), nodes.last(), "{name}: {cycle}");
    }
}

#[test]
fn self_reference_is_a_cycle() {
    let compilation = compile_fixture("self-reference");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"GRAPH001".to_string()));
}

#[test]
fn invalid_sql_reports_a_parse_error() {
    let compilation = compile_fixture("invalid-sql");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PARSE001".to_string()));
}

#[test]
fn malformed_directive_reports_a_metadata_error() {
    let compilation = compile_fixture("malformed-directive");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PARSE002".to_string()));
}

#[test]
fn unknown_directive_is_only_a_warning() {
    let compilation = compile_fixture("unknown-directive");
    assert!(compilation.is_ok());
    assert!(codes(&compilation).contains(&"PARSE003".to_string()));
}

#[test]
fn duplicate_model_id_is_reported() {
    let compilation = compile_fixture("duplicate-model-id");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PROJECT002".to_string()));
}

#[test]
fn duplicate_pinned_id_is_reported() {
    let compilation = compile_fixture("duplicate-pinned-id");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PROJECT002".to_string()));
}

#[test]
fn duplicate_namespace_is_reported() {
    let compilation = compile_fixture("duplicate-namespace");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PROJECT003".to_string()));
}

#[test]
fn unresolved_relations_are_registered_as_sources() {
    let compilation = compile_fixture("basic-multi-root");
    let sources: Vec<String> = compilation
        .sources()
        .into_iter()
        .map(|source| source.logical_name())
        .collect();
    assert_eq!(sources, vec!["external.raw_assay_results"]);
}

#[test]
fn trino_syntax_workspace_compiles() {
    let compilation = compile_fixture("trino-syntax");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["trino.items", "trino.marts", "trino.raw"]
    );
    assert_eq!(
        dependency_names(&compilation, "trino.raw"),
        vec!["tpch.tiny.orders"]
    );
    assert_eq!(
        dependency_names(&compilation, "trino.items"),
        vec!["trino.raw"]
    );
    assert_eq!(
        dependency_names(&compilation, "trino.marts"),
        vec!["trino.items"]
    );
    let order: Vec<String> = compilation
        .build_order()
        .into_iter()
        .map(|id| id.logical_name())
        .collect();
    assert_eq!(order, vec!["trino.raw", "trino.items", "trino.marts"]);
}

/// Architecture test: the resolver and DAG are usable without filesystem
/// discovery, proving the semantic core is not coupled to the native
/// frontend.
#[test]
fn compiles_from_an_in_memory_semantic_project() {
    use phlo_transform_core::SemanticModel;
    use phlo_transform_core::SemanticProject;

    let raw = SemanticModel::in_memory(
        ModelId::parse("assay.raw").unwrap(),
        "select * from external.raw_assay_results",
    );
    let results = SemanticModel::in_memory(
        ModelId::parse("assay.results").unwrap(),
        "select * from assay.raw",
    );
    let monthly = SemanticModel::in_memory(
        ModelId::parse("reporting.monthly").unwrap(),
        "select * from assay.results",
    );

    let project = SemanticProject::in_memory(vec![monthly, raw, results]);
    let compilation = compile(&project);

    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["assay.raw", "assay.results", "reporting.monthly"]
    );
    assert_eq!(
        dependency_names(&compilation, "reporting.monthly"),
        vec!["assay.results"]
    );
}

#[test]
fn identity_helpers_reject_malformed_ids() {
    assert_eq!(
        ModelId::parse("assay"),
        Err(IdentityError::MissingPath("assay".to_string()))
    );
}

#[test]
fn materialization_and_metadata_follow_configured_precedence() {
    use phlo_transform_core::Materialization;

    let compilation = compile_fixture("materialization");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let config = |name: &str| {
        compilation
            .model(&ModelId::parse(name).unwrap())
            .unwrap()
            .config
            .clone()
    };

    // Root default (table) with root owner and tags.
    let staging = config("assay.staging.raw");
    assert_eq!(staging.materialization, Materialization::Table);
    assert_eq!(staging.tags, vec!["assay"]);
    assert_eq!(staging.owner.as_deref(), Some("assay-team"));
    assert_eq!(staging.schema, None);

    // Folder override: view, extra tag, folder schema.
    let results = config("assay.marts.results");
    assert_eq!(results.materialization, Materialization::View);
    assert_eq!(results.tags, vec!["assay", "gold"]);
    assert_eq!(results.schema.as_deref(), Some("marts"));

    // Model directive beats the folder default.
    let direct = config("assay.marts.direct");
    assert_eq!(direct.materialization, Materialization::Table);
}

#[test]
fn physical_targets_reflect_workspace_defaults() {
    let compilation = compile_fixture("materialization");
    let staging = compilation
        .model(&ModelId::parse("assay.staging.raw").unwrap())
        .unwrap();
    assert_eq!(staging.target.catalog.as_deref(), Some("memory"));
    assert_eq!(staging.target.schema, "analytics");
    assert_eq!(staging.target.table, "assay__staging__raw");

    // A folder schema override changes the target schema.
    let results = compilation
        .model(&ModelId::parse("assay.marts.results").unwrap())
        .unwrap();
    assert_eq!(results.target.schema, "marts");
}

#[test]
fn compiled_sql_rewrites_models_and_preserves_sources() {
    let compilation = compile_fixture("compiled-sql");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let results = compilation
        .model(&ModelId::parse("assay.results").unwrap())
        .unwrap();
    // External sources take the configured catalog: `external.local_raw`
    // would otherwise resolve through the session catalog — under a
    // candidate environment that is the wrong branch, or no catalog at all.
    assert!(
        results.compiled_sql.contains("memory.external.local_raw"),
        "{}",
        results.compiled_sql
    );
    // Workspace relations become physical targets.
    assert!(
        results
            .compiled_sql
            .contains(r#""memory"."analytics"."assay__raw""#),
        "{}",
        results.compiled_sql
    );
    assert_eq!(
        results.compiled_sql.matches("assay__raw").count(),
        1,
        "{}",
        results.compiled_sql
    );
    // The CTE named `raw` is not rewritten.
    assert!(
        results.compiled_sql.contains("FROM raw"),
        "{}",
        results.compiled_sql
    );
}

#[test]
fn discovers_and_compiles_custom_tests() {
    let compilation = compile_fixture("tests-suite");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let names: Vec<String> = compilation
        .tests
        .iter()
        .map(|test| test.id.to_string())
        .collect();
    assert_eq!(names, vec!["raw_not_null", "results_positive"]);

    let test = compilation
        .tests
        .iter()
        .find(|test| test.id.to_string() == "results_positive")
        .unwrap();
    assert_eq!(test.targets, vec![ModelId::parse("assay.results").unwrap()]);
    assert!(
        test.compiled_sql.contains(r#""assay"."results""#),
        "{}",
        test.compiled_sql
    );
    assert_eq!(
        compilation
            .tests_for(&ModelId::parse("assay.results").unwrap())
            .len(),
        1
    );
}

#[test]
fn colliding_physical_targets_are_reported() {
    let compilation = compile_fixture("target-collision");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"PROJECT007".to_string()));
}

#[test]
fn discovery_attaches_contracts_and_generates_tests() {
    let compilation = compile_fixture("contracts");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let model = compilation
        .model(&ModelId::parse("assay.results").unwrap())
        .expect("model");
    let contract = model.contract.as_ref().expect("contract attached");
    assert!(contract.enforced);
    assert_eq!(contract.columns.len(), 1);
    assert_eq!(contract.columns[0].name, "sample_id");

    // @key generates not_null + unique tests.
    let generated: Vec<String> = compilation
        .tests
        .iter()
        .filter(|test| test.generated)
        .map(|test| test.id.to_string())
        .collect();
    assert_eq!(generated.len(), 2, "{generated:?}");

    // Unknown schema makes the contract a warning, not an error.
    assert!(compilation.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "TYPE005" && diagnostic.severity == Severity::Warning
    }));
}

fn compile_daily_sales(section: &str) -> phlo_transform_core::Compilation {
    let workspace = tempfile::tempdir().unwrap();
    let models = workspace.path().join("transforms/gold");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(
        models.join("daily_sales.sql"),
        "select 1 as orders, 'Leeds' as town\n",
    )
    .unwrap();
    std::fs::write(
        workspace.path().join("phlo.toml"),
        format!("[model.{section}.contract]\nenforced = true\n[model.{section}.columns.city]\ntype = \"VARCHAR\"\n"),
    )
    .unwrap();
    compile(&load_project(workspace.path()).expect("workspace should load"))
}

/// A model whose own name has an underscore is found by either spelling.
#[test]
fn contracts_find_models_with_underscores_in_their_name() {
    for key in ["\"gold.daily_sales\"", "gold_daily_sales"] {
        let compilation = compile_daily_sales(key);
        assert_eq!(codes(&compilation), vec!["TYPE005"], "{key}");
        assert!(!compilation.is_ok(), "{key}");
    }
}

#[test]
fn a_section_that_names_no_model_is_an_error() {
    let compilation = compile_daily_sales("daily_sales");
    assert_eq!(codes(&compilation), vec!["CONFIG001"]);
    assert!(!compilation.is_ok());
}

/// Two spellings of one name, such as in two contract files, would undo each other.
#[test]
fn two_sections_for_one_model_are_an_error() {
    let workspace = tempfile::tempdir().unwrap();
    for (path, text) in [
        ("transforms/gold/daily_sales.sql", "select 1 as orders\n"),
        (
            "contracts/a.toml",
            "[model.\"gold.daily_sales\".contract]\nenforced = true\n",
        ),
        (
            "contracts/b.toml",
            "[model.gold_daily_sales.columns.orders]\ntype = \"integer\"\n",
        ),
    ] {
        let path = workspace.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let compilation = compile(&load_project(workspace.path()).expect("workspace should load"));
    assert_eq!(codes(&compilation), vec!["CONFIG001"]);
    assert_eq!(
        compilation.diagnostics[0].path.as_deref(),
        Some("contracts/b.toml")
    );
}

/// `[model.<name>.renames]` lands on the contract so schema and contract
/// diffs can classify a remove+add pair as a rename.
#[test]
fn discovery_attaches_declared_renames() {
    let compilation = compile_fixture("contract-renames");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let contract = compilation
        .model(&ModelId::parse("assay.results").unwrap())
        .expect("model")
        .contract
        .as_ref()
        .expect("contract attached");
    assert_eq!(
        contract.renames.get("result_value").map(String::as_str),
        Some("concentration")
    );
}

#[test]
fn models_expose_workflow_ownership() {
    let compilation = compile_fixture("cross-workflow");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let batches = compilation
        .model(&ModelId::parse("manufacturing.batches").unwrap())
        .unwrap();
    assert_eq!(batches.workflow.as_deref(), Some("manufacturing"));
}

#[test]
fn cross_workflow_policy_can_error() {
    let compilation = compile_fixture("cross-workflow-policy");
    assert!(!compilation.is_ok());
    assert!(codes(&compilation).contains(&"DEPENDENCIES001".to_string()));
    assert!(compilation
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity == Severity::Error));
}

/// CSV files under `seeds/` become runnable inputs: their content hash is
/// the seed version and `[seeds] schema` picks the target schema.
#[test]
fn csv_seeds_are_discovered_and_compiled() {
    let project = load_project(&fixture("native-seeds")).expect("workspace should load");
    assert_eq!(project.seeds.len(), 1);
    let seed = &project.seeds[0];
    assert_eq!(seed.name, "raw_events");
    assert_eq!(seed.path, PathBuf::from("seeds/raw_events.csv"));
    assert_eq!(seed.schema.as_deref(), Some("raw"));
    assert_eq!(seed.columns, vec!["id".to_string(), "status".to_string()]);
    assert!(!seed.content_hash.is_empty());

    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(compilation.check_report().seed_count, 1);
    let compiled_seed = &compilation.seeds[0];
    assert_eq!(
        compiled_seed.relation(None, "default").display(),
        "raw.raw_events"
    );

    // The model reads the seed's relation as a source.
    assert_eq!(
        dependency_names(&compilation, "main.stg_events"),
        vec!["raw.raw_events"]
    );
}

/// `-- @ephemeral` models are inlined into dependents as derived tables,
/// transitively expanded, and stay in the dependency graph for lineage.
#[test]
fn ephemeral_models_inline_into_dependents() {
    let compilation = compile_fixture("ephemeral");
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    assert_eq!(
        model_names(&compilation),
        vec!["main.customers", "main.order_filters", "main.stg_orders"]
    );

    // Graph edges still record the ephemeral hops for lineage and versions.
    assert_eq!(
        dependency_names(&compilation, "main.order_filters"),
        vec!["main.stg_orders"]
    );
    assert_eq!(
        dependency_names(&compilation, "main.customers"),
        vec!["main.order_filters"]
    );

    let customers = compilation
        .model(&ModelId::parse("main.customers").unwrap())
        .unwrap();
    // Both references to `order_filters` become derived tables; the nested
    // `stg_orders` reference is expanded inside them. The user's aliases
    // (`o`, `o2`) are preserved on the derived tables.
    assert!(
        customers.compiled_sql.contains(") o JOIN"),
        "{}",
        customers.compiled_sql
    );
    assert!(
        customers.compiled_sql.contains(") o2 ON"),
        "{}",
        customers.compiled_sql
    );
    assert!(
        customers
            .compiled_sql
            .contains(") AS stg_orders WHERE amount > 0"),
        "{}",
        customers.compiled_sql
    );
    assert_eq!(
        customers
            .compiled_sql
            .matches("external.raw_orders")
            .count(),
        2,
        "{}",
        customers.compiled_sql
    );
    assert!(
        !customers.compiled_sql.contains("main__"),
        "{}",
        customers.compiled_sql
    );

    // The ephemeral model itself compiles to the fully expanded form.
    let order_filters = compilation
        .model(&ModelId::parse("main.order_filters").unwrap())
        .unwrap();
    assert!(
        order_filters.compiled_sql.contains("external.raw_orders"),
        "{}",
        order_filters.compiled_sql
    );

    // `-- @not-null order_id` on an ephemeral model generates a test against
    // the expanded query as a derived table — the physical target is never
    // materialised, so it must not appear in the test SQL.
    let test = compilation
        .tests
        .iter()
        .find(|test| test.id.name().contains("order_filters"))
        .expect("generated not-null test for order_filters");
    assert!(test.sql.contains("external.raw_orders"), "{}", test.sql);
    assert!(test.sql.contains(") AS \"order_filters\""), "{}", test.sql);
    assert!(!test.sql.contains("main.order_filters"), "{}", test.sql);
    assert!(test.sql.contains("\"order_id\" is null"), "{}", test.sql);
}

fn compile_files(files: &[(&str, &str)]) -> phlo_transform_core::Compilation {
    let workspace = tempfile::tempdir().unwrap();
    for (path, text) in files {
        let path = workspace.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    compile(&load_project(workspace.path()).expect("workspace should load"))
}

#[test]
fn a_model_setting_that_means_nothing_is_an_error() {
    for (settings, problem) in [
        (
            "columns.id]\ntype = \"bigintt\"",
            "the unknown type `bigintt`",
        ),
        (
            "incremental]\nstrategy = \"keyed\"",
            "`strategy = \"keyed\"`",
        ),
        ("incremental]\nstrategy = \"key\"", "needs `key`"),
        ("incremental]\nkey = \"id\"", "`strategy = \"\"`"),
        (
            "incremental]\nstrategy = \"append\"\noverlap = \"2h\"",
            "only for the `time-window`",
        ),
        (
            "incremental]\nstrategy = \"time-window\"\ncolumn = \"id\"\noverlap = \"2 weeks\"",
            "`overlap = \"2 weeks\"`",
        ),
    ] {
        let toml = format!("[model.\"gold.m\".{settings}\n");
        let compilation = compile_files(&[
            ("transforms/gold/m.sql", "select 1 as id\n"),
            ("phlo.toml", &toml),
        ]);
        assert_eq!(codes(&compilation), vec!["CONFIG001"], "{toml}");
        let message = &compilation.diagnostics[0].message;
        assert!(message.contains(problem), "{message}");
        assert!(!compilation.is_ok());
    }
}

fn contract_messages(sql: &str, columns: &str) -> Vec<(Severity, String)> {
    compile_files(&[
        ("transforms/gold/m.sql", sql),
        ("seeds/pay.csv", "id,amount\n1,2\n"),
        (
            "phlo.toml",
            &format!(
                "[model.\"gold.m\"]\ncontract = {{ enforced = true }}\ncolumns = {{ {columns} }}\n"
            ),
        ),
    ])
    .diagnostics
    .into_iter()
    .map(|diagnostic| (diagnostic.severity, diagnostic.message))
    .collect()
}

#[test]
fn a_contract_type_that_cannot_be_compared_is_no_error() {
    let found = contract_messages("select uuid() as id\n", "id = { type = \"uuid\" }");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, Severity::Warning);
    assert!(found[0].1.contains("`uuid` of column `id` is not checked"));
}

/// These are the spellings that `phlo transform contract` writes.
#[test]
fn a_contract_reads_every_type_that_it_can_be_given() {
    for (value, spelling) in [
        ("now()", "timestamp with time zone"),
        ("now()", "timestamp(6) with time zone"),
        ("cast('a' as timestamp)", "timestamp"),
        ("cast(1 as double)", "double precision"),
        ("cast(null as array(varchar))", "array"),
        ("cast(null as array(varchar))", "array(varchar)"),
    ] {
        let sql = format!("select {value} as c\n");
        let found = contract_messages(&sql, &format!("c = {{ type = \"{spelling}\" }}"));
        assert!(found.is_empty(), "{spelling}: {found:?}");
        let found = contract_messages(&sql, "c = { type = \"bigint\" }");
        assert_eq!(found.len(), 1, "{spelling}: {found:?}");
    }
}

/// The rest of the query can leave out the rows that an outer join adds, and
/// a seed's cell can be empty or not. A test looks at the rows.
#[test]
fn a_not_null_contract_does_not_refuse_what_can_be_filled() {
    for sql in [
        "select b.id from raw.t t left join pay b on t.id = b.id where b.id is not null\n",
        "select id from pay p full join pay q using (id)\n",
        "select id from pay\n",
        "select trim(id) as id from pay\n",
        "select case when id = '1' then 'a' when id <> '1' then 'b' end as id from pay\n",
        "select try_cast(id as bigint) as id from pay\n",
    ] {
        let found = contract_messages(sql, "id = { nullable = false }");
        assert!(
            found.iter().all(|(level, _)| *level != Severity::Error),
            "{sql}: {found:?}"
        );
    }
}

#[test]
fn an_unknown_section_is_a_warning() {
    let compilation = compile_files(&[
        ("transforms/gold/m.sql", "select 1 as id\n"),
        (
            "phlo.toml",
            "[modle.\"gold.m\".contract]\nenforced = true\n",
        ),
    ]);
    assert!(compilation.is_ok());
    assert_eq!(
        compilation.diagnostics[0].message,
        "nothing reads the section `modle`"
    );
}

#[test]
fn a_contract_is_checked_whatever_the_case_of_its_names() {
    let compilation = compile_files(&[
        ("transforms/gold/m.sql", "select 1 as Total\n"),
        (
            "phlo.toml",
            "[model.\"gold.m\"]\ncontract = { enforced = true }\ncolumns = { total = { type = \"varchar\" } }\n",
        ),
    ]);
    assert_eq!(
        compilation.diagnostics.len(),
        1,
        "{:?}",
        compilation.diagnostics
    );
    assert!(compilation.diagnostics[0]
        .message
        .contains("expects VARCHAR"));
}

/// Whether a value from `raw.t` can be NULL is not known, so a test looks.
#[test]
fn a_not_null_contract_that_sql_cannot_settle_becomes_a_test() {
    let contract = |enforced: bool| {
        let toml = format!(
            "[model.\"gold.m\"]\ncontract = {{ enforced = {enforced} }}\n\
             columns = {{ id = {{ nullable = false }}, one = {{ nullable = false }} }}\n"
        );
        let compilation = compile_files(&[
            ("transforms/gold/m.sql", "select id, 1 as one from raw.t\n"),
            ("phlo.toml", &toml),
        ]);
        compilation
            .tests
            .iter()
            .map(|test| test.id.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(contract(true), ["gold.m.generated.not_null_id"]);
    assert!(contract(false).is_empty());
}

#[test]
fn a_changed_assertion_changes_the_version() {
    let version = |sql: &str| {
        compile_files(&[("transforms/gold/m.sql", sql)]).models[0]
            .version
            .hash
            .clone()
    };
    assert_ne!(
        version("select id from raw.t\n"),
        version("-- @not-null id\nselect id from raw.t\n")
    );
}

#[test]
fn reads_syntax_that_only_one_engine_has() {
    for sql in [
        "select list_transform([1, 2], lambda x: x + 1) as l",
        "with a as materialized (select id from raw.t) select id from a",
        "select cast(json_parse(tags) as array(varchar)) as tags, \
         cast(json_parse(tags) as map(varchar, bigint)) as counts from raw.t",
    ] {
        let compilation = compile_files(&[("transforms/gold/m.sql", sql)]);
        assert!(compilation.is_ok(), "{sql}: {:?}", compilation.diagnostics);
    }
}

#[test]
fn a_file_that_sql_reads_directly_keeps_its_name() {
    let compilation = compile_files(&[
        (
            "transforms/gold/m.sql",
            "select * from 'data/a.csv' join raw.t using (id)\n",
        ),
        ("phlo.toml", "[transform]\ndefault_catalog = \"lake\"\n"),
    ]);
    let sql = &compilation.models[0].compiled_sql;
    assert!(sql.contains("FROM 'data/a.csv' JOIN lake.raw.t"), "{sql}");
}

#[test]
fn a_broken_model_leaves_the_others_usable() {
    let compilation = compile_files(&[
        ("transforms/gold/good.sql", "select id from raw.t\n"),
        ("transforms/gold/bad.sql", "selec id from raw.t\n"),
        ("transforms/gold/on_bad.sql", "select id from gold.bad\n"),
        (
            "transforms/gold/shared.sql",
            "-- @ephemeral\nselec id from raw.t\n",
        ),
        (
            "transforms/gold/inlines.sql",
            "select id from gold.shared\n",
        ),
        ("transforms/gold/loop_a.sql", "select id from gold.loop_b\n"),
        ("transforms/gold/loop_b.sql", "select id from gold.loop_a\n"),
        (
            "transforms/gold/on_loop.sql",
            "select id from gold.loop_a\n",
        ),
    ]);
    assert!(!compilation.is_ok(), "check still fails");
    assert_eq!(compilation.workspace_errors().count(), 0);
    let names = |ids: Vec<&ModelId>| -> Vec<String> {
        ids.into_iter().map(ModelId::logical_name).collect()
    };
    assert_eq!(
        names(compilation.broken.keys().collect()),
        [
            "gold.bad",
            "gold.inlines",
            "gold.loop_a",
            "gold.loop_b",
            "gold.on_loop",
            "gold.shared"
        ]
    );
    let reason = |name: &str| compilation.broken[&ModelId::parse(name).unwrap()].clone();
    assert!(reason("gold.inlines").contains("gold.shared"));
    assert!(reason("gold.on_loop").contains("cycle"));
    assert_eq!(
        names(compilation.held_back().iter().collect()),
        ["gold.on_bad"]
    );
    let good = compilation.model(&ModelId::parse("gold.good").unwrap());
    assert!(!good.unwrap().compiled_sql.is_empty());
}

#[test]
fn a_test_that_cannot_run_is_no_error_of_the_workspace() {
    let compilation = compile_files(&[
        ("transforms/gold/orders.sql", "select id from raw.t\n"),
        ("transforms/gold/other.sql", "select id from raw.t\n"),
        ("transforms/silver/other.sql", "select id from raw.t\n"),
        (
            "tests/typo.sql",
            "-- not gold.other\nselec o.id from gold.orders o\n",
        ),
        ("tests/unclear.sql", "select * from other\n"),
        ("tests/fine.sql", "select * from gold.orders where id < 0\n"),
    ]);
    assert!(!compilation.is_ok(), "check still fails");
    assert_eq!(compilation.workspace_errors().count(), 0);
    assert!(compilation.broken.is_empty());

    let problems: Vec<_> = compilation
        .errors()
        .map(|problem| problem.test.clone().unwrap())
        .collect();
    assert_eq!(problems, ["typo", "unclear"]);
    let test = |name: &str| {
        let found = compilation
            .tests
            .iter()
            .find(|test| test.id.to_string() == name);
        found.unwrap()
    };
    assert_eq!(test("fine").problem, None);
    let reason = test("typo").problem.clone().unwrap();
    assert!(
        reason.contains("tests/typo.sql:2: could not parse"),
        "{reason}"
    );
    let targets: Vec<String> = test("typo")
        .targets
        .iter()
        .map(ModelId::logical_name)
        .collect();
    assert_eq!(targets, ["gold.orders"]);
    assert!(test("unclear")
        .problem
        .clone()
        .unwrap()
        .contains("ambiguous"));
}
