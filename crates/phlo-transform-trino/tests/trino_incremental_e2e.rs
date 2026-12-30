//! Live Trino/Iceberg incremental `MERGE` end-to-end test.
//!
//! Starts Nessie + Trino (dynamic Iceberg catalogs), bootstraps an incremental
//! key model, changes the source, and verifies the next run merges (updates and
//! inserts) rather than rebuilding, idempotently; then runs single
//! partitions of a partition model and a full refresh. Ignored by default.

use std::sync::Arc;
use std::time::Duration;

use testcontainers::core::{Healthcheck, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use phlo_transform_core::{
    compile, IncrementalStrategy, Materialization, ModelId, Selection, SemanticModel,
    SemanticProject, WorkspaceDefaults,
};
use phlo_transform_engine::{
    diff, Adapter, CatalogRequest, DiffPolicy, DiffRequest, DiffStrategy, PlanOptions, Planner,
    RunOptions, Runner, SqliteStateStore,
};
use phlo_transform_nessie::{NessieConfig, NessieRestClient};
use phlo_transform_trino::{TrinoAdapter, TrinoConfig};

const TRINO_CONFIG: &str = "\
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
catalog.management=dynamic
catalog.store=memory
";

fn project(sql: &str) -> SemanticProject {
    let mut events = SemanticModel::in_memory(ModelId::parse("assay.events").unwrap(), sql);
    events.config.materialization = Materialization::Incremental;
    events.config.incremental = Some(IncrementalStrategy::Key {
        columns: vec!["id".to_string()],
    });

    let mut project = SemanticProject::in_memory(vec![events]);
    project.defaults = WorkspaceDefaults {
        materialization: Materialization::Incremental,
        catalog: Some("phlo".to_string()),
        schema: Some("default".to_string()),
    };
    project
}

async fn apply(
    adapter: Arc<TrinoAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &phlo_transform_core::Compilation,
) -> phlo_transform_engine::RunResult {
    let selected = Selection::all(compilation);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            compilation,
            &selected,
            Some("main".to_string()),
            &PlanOptions::default(),
        )
        .await
        .expect("plan");
    Runner::new(adapter, Some(state))
        .apply(
            compilation,
            &plan,
            &RunOptions {
                environment: Some("main".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .expect("apply")
}

async fn rows(adapter: &TrinoAdapter) -> Vec<Vec<String>> {
    adapter
        .execute("SELECT id, value FROM phlo.default.assay__events ORDER BY id")
        .await
        .expect("read")
        .rows
}

#[tokio::test]
#[ignore = "requires Docker; run with --ignored"]
async fn incremental_key_merges_on_trino_iceberg() {
    let suffix = std::process::id();
    let network = format!("phlo-inc-it-{suffix}");
    let nessie_name = format!("phlo-inc-nessie-{suffix}");

    let _nessie = GenericImage::new("ghcr.io/projectnessie/nessie", "latest")
        .with_wait_for(WaitFor::message_on_stdout(
            "Listening on: http://0.0.0.0:19120",
        ))
        .with_exposed_port(19120.tcp())
        .with_container_name(&nessie_name)
        .with_network(&network)
        .with_startup_timeout(Duration::from_secs(240))
        .start()
        .await
        .expect("nessie");

    let trino = GenericImage::new("trinodb/trino", "latest")
        .with_wait_for(WaitFor::healthcheck())
        .with_exposed_port(8080.tcp())
        // The image's own check gives up after 40 seconds, and looks only every 10.
        .with_health_check(
            Healthcheck::cmd_shell("/usr/lib/trino/bin/health-check")
                .with_interval(Duration::from_secs(2))
                .with_retries(150),
        )
        .with_container_name(format!("phlo-inc-trino-{suffix}"))
        .with_network(&network)
        .with_copy_to(
            "/etc/trino/config.properties",
            TRINO_CONFIG.as_bytes().to_vec(),
        )
        .with_startup_timeout(Duration::from_secs(300))
        .start()
        .await
        .expect("trino");

    let trino_port = trino.get_host_port_ipv4(8080).await.expect("trino port");
    let nessie_port = _nessie
        .get_host_port_ipv4(19120)
        .await
        .expect("nessie port");

    let adapter = Arc::new(
        TrinoAdapter::new(TrinoConfig::new(format!("http://127.0.0.1:{trino_port}")))
            .expect("adapter"),
    );
    let _nessie_client =
        NessieRestClient::new(NessieConfig::new(format!("http://127.0.0.1:{nessie_port}")))
            .expect("nessie client");

    adapter
        .ensure_catalog(&CatalogRequest {
            catalog: "phlo".to_string(),
            reference: Some("main".to_string()),
            nessie_uri: Some(format!("http://{nessie_name}:19120")),
            warehouse: Some("local:///tmp/phlo-warehouse".to_string()),
        })
        .await
        .expect("catalog");
    adapter
        .ensure_schema(&phlo_transform_core::Relation {
            catalog: Some("phlo".to_string()),
            schema: "default".to_string(),
            table: String::new(),
        })
        .await
        .expect("schema");
    adapter
        .execute(
            "CREATE TABLE phlo.default.seed AS \
             SELECT 1 AS id, 10 AS value UNION ALL SELECT 2, 20",
        )
        .await
        .expect("seed");

    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let model_sql = "select id, value from phlo.default.seed";

    // Bootstrap: target does not exist, so the engine creates the table.
    let first = compile(&project(model_sql));
    assert!(first.is_ok(), "{:?}", first.diagnostics);
    let run = apply(adapter.clone(), state.clone(), &first).await;
    assert_eq!(run.status, phlo_transform_engine::ExecutionStatus::Passed);
    assert_eq!(rows(&adapter).await, vec![vec!["1", "10"], vec!["2", "20"]]);

    // Change the source, force a rebuild of the model, and expect a MERGE.
    adapter
        .execute("UPDATE phlo.default.seed SET value = 25 WHERE id = 2")
        .await
        .expect("update seed");
    adapter
        .execute("INSERT INTO phlo.default.seed VALUES (3, 30)")
        .await
        .expect("insert seed");

    let second = compile(&project(
        "select id, value from phlo.default.seed where true",
    ));
    assert!(second.is_ok(), "{:?}", second.diagnostics);
    let run = apply(adapter.clone(), state.clone(), &second).await;
    assert_eq!(run.status, phlo_transform_engine::ExecutionStatus::Passed);
    assert_eq!(
        rows(&adapter).await,
        vec![vec!["1", "10"], vec!["2", "25"], vec!["3", "30"]]
    );

    // Re-applying an equivalent merge is idempotent.
    let third = compile(&project(
        "select id, value from phlo.default.seed where true and true",
    ));
    let run = apply(adapter.clone(), state.clone(), &third).await;
    assert_eq!(run.status, phlo_transform_engine::ExecutionStatus::Passed);
    assert_eq!(rows(&adapter).await.len(), 3);

    // Partition-aware diff uses Iceberg partition metadata ($partitions).
    adapter
        .execute(
            "CREATE TABLE phlo.default.part_base WITH (partitioning = ARRAY['d']) AS \
             SELECT 1 AS id, DATE '2026-09-09' AS d UNION ALL SELECT 2, DATE '2026-09-10'",
        )
        .await
        .expect("partitioned base");
    adapter
        .execute(
            "CREATE TABLE phlo.default.part_candidate WITH (partitioning = ARRAY['d']) AS \
             SELECT 1 AS id, DATE '2026-09-09' AS d UNION ALL SELECT 3, DATE '2026-09-11'",
        )
        .await
        .expect("partitioned candidate");

    let relation = |table: &str| phlo_transform_core::Relation {
        catalog: Some("phlo".to_string()),
        schema: "default".to_string(),
        table: table.to_string(),
    };
    let report = diff(
        adapter.clone(),
        &DiffRequest {
            model: "assay.partitioned".to_string(),
            candidate_relation: relation("part_candidate"),
            base_relation: relation("part_base"),
            candidate_ref: None,
            base_ref: None,
            candidate_version: None,
            base_version: None,
            key_columns: Vec::new(),
            columns: Vec::new(),
            strategy: DiffStrategy::Partition {
                columns: vec!["d".to_string()],
            },
            policy: DiffPolicy::default(),
            sample_fraction: None,
            renames: Default::default(),
        },
    )
    .await
    .expect("partition diff");
    assert!(
        report.coverage.contains("partition metadata"),
        "{}",
        report.coverage
    );
    assert_eq!(report.partitions_added.len(), 1);
    assert_eq!(report.partitions_removed.len(), 1);

    // One-partition runs and full refresh, as phlo's daily assets use them.
    adapter
        .execute(
            "CREATE TABLE phlo.default.daily_source AS \
             SELECT 1 AS id, DATE '2026-09-09' AS d, 10 AS amount \
             UNION ALL SELECT 2, DATE '2026-09-10', 20",
        )
        .await
        .expect("daily source");
    let daily = || {
        let mut model = SemanticModel::in_memory(
            ModelId::parse("assay.daily").unwrap(),
            "select d, sum(amount) as total from phlo.default.daily_source group by d",
        );
        model.config.materialization = Materialization::Incremental;
        model.config.incremental = Some(IncrementalStrategy::Partition {
            columns: vec!["d".to_string()],
        });
        let mut project = SemanticProject::in_memory(vec![model]);
        project.defaults = WorkspaceDefaults {
            materialization: Materialization::Incremental,
            catalog: Some("phlo".to_string()),
            schema: Some("default".to_string()),
        };
        let compilation = compile(&project);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };
    let run_with = |options: PlanOptions| {
        let adapter = adapter.clone();
        let state = state.clone();
        async move {
            let compilation = daily();
            let plan = Planner::new(adapter.clone(), Some(state.clone()))
                .plan(
                    &compilation,
                    &Selection::all(&compilation),
                    Some("main".to_string()),
                    &options,
                )
                .await
                .expect("plan");
            Runner::new(adapter, Some(state))
                .apply(
                    &compilation,
                    &plan,
                    &RunOptions {
                        environment: Some("main".to_string()),
                        run_tests: false,
                        ..Default::default()
                    },
                )
                .await
                .expect("apply")
        }
    };
    let totals = || async {
        adapter
            .execute("SELECT CAST(d AS VARCHAR), total FROM phlo.default.assay__daily ORDER BY d")
            .await
            .expect("read daily")
            .rows
    };
    let partition = |value: &str| PlanOptions {
        partition: Some(value.to_string()),
        ..PlanOptions::default()
    };

    // The first partition run creates the table holding that day only.
    let run = run_with(partition("2026-09-09")).await;
    assert_eq!(run.status, phlo_transform_engine::ExecutionStatus::Passed);
    assert_eq!(totals().await, vec![vec!["2026-09-09", "10"]]);
    // The next day is added without touching the first.
    run_with(partition("2026-09-10")).await;
    assert_eq!(
        totals().await,
        vec![vec!["2026-09-09", "10"], vec!["2026-09-10", "20"]]
    );
    // Both days change in the source; re-running one day replaces only it.
    adapter
        .execute("UPDATE phlo.default.daily_source SET amount = amount + 100")
        .await
        .expect("update daily source");
    run_with(partition("2026-09-10")).await;
    assert_eq!(
        totals().await,
        vec![vec!["2026-09-09", "10"], vec!["2026-09-10", "120"]]
    );
    // A full refresh rebuilds every partition.
    let run = run_with(PlanOptions {
        full_refresh: true,
        ..PlanOptions::default()
    })
    .await;
    assert_eq!(run.status, phlo_transform_engine::ExecutionStatus::Passed);
    assert_eq!(
        totals().await,
        vec![vec!["2026-09-09", "110"], vec!["2026-09-10", "120"]]
    );
}
