//! Live Snowflake end-to-end test.
//!
//! Talks to the Snowflake SQL API at `PHLO_TEST_SNOWFLAKE_ENDPOINT` (CI runs
//! the fakesnow emulator; point it at a real account with
//! `PHLO_TEST_SNOWFLAKE_ACCOUNT`, `_USER`, `_TOKEN` and `_WAREHOUSE`), then
//! builds a view, a table, a keyed incremental model
//! (bootstrap, then delete-and-insert merge), single partitions of a
//! partition model and a full refresh, checking the rows each time. Ignored
//! by default.

use std::sync::Arc;

use phlo_transform_core::{
    compile, Compilation, IncrementalStrategy, Materialization, ModelId, Selection, SemanticModel,
    SemanticProject, WorkspaceDefaults,
};
use phlo_transform_engine::{
    Adapter, ExecutionStatus, PlanOptions, Planner, RunOptions, RunResult, Runner, SqliteStateStore,
};
use phlo_transform_snowflake::{SnowflakeAdapter, SnowflakeAuth, SnowflakeConfig};

fn model(name: &str, sql: &str, materialization: Materialization) -> SemanticModel {
    let mut model = SemanticModel::in_memory(ModelId::parse(name).unwrap(), sql);
    model.config.materialization = materialization;
    model
}

fn workspace(source_filter: &str) -> Compilation {
    let mut orders = model(
        "shop.orders",
        &format!("select id, amount, d from phlo_e2e.raw.orders {source_filter}"),
        Materialization::Incremental,
    );
    orders.config.incremental = Some(IncrementalStrategy::Key {
        columns: vec!["id".to_string()],
    });
    let mut daily = model(
        "shop.daily",
        "select d, cast(sum(amount) as bigint) as total from phlo_e2e.raw.orders group by d",
        Materialization::Incremental,
    );
    daily.config.incremental = Some(IncrementalStrategy::Partition {
        columns: vec!["d".to_string()],
    });
    let big = model(
        "shop.big_orders",
        "select id, amount from shop.orders where amount >= 20",
        Materialization::View,
    );
    let summary = model(
        "shop.summary",
        "select count(*) as orders, cast(sum(amount) as bigint) as amount from shop.orders",
        Materialization::Table,
    );
    let mut project = SemanticProject::in_memory(vec![orders, daily, big, summary]);
    project.defaults = WorkspaceDefaults {
        materialization: Materialization::Table,
        catalog: Some("phlo_e2e".to_string()),
        schema: Some("analytics".to_string()),
    };
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

async fn run(
    adapter: &Arc<SnowflakeAdapter>,
    state: &Arc<SqliteStateStore>,
    compilation: &Compilation,
    selection: Selection,
    options: PlanOptions,
) -> RunResult {
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(compilation, &selection, None, &options)
        .await
        .expect("plan");
    let result = Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            compilation,
            &plan,
            &RunOptions {
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .expect("apply");
    assert_eq!(result.status, ExecutionStatus::Passed, "{result:?}");
    result
}

async fn rows(adapter: &SnowflakeAdapter, sql: &str) -> Vec<Vec<String>> {
    adapter.execute(sql).await.expect(sql).rows
}

fn only(compilation: &Compilation, name: &str) -> Selection {
    Selection::of(compilation, &[ModelId::parse(name).unwrap()])
}

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

#[tokio::test]
#[ignore = "requires a Snowflake SQL API (fakesnow); run with --ignored"]
async fn models_build_on_snowflake() {
    let mut config = SnowflakeConfig::new(
        env("PHLO_TEST_SNOWFLAKE_ACCOUNT", "test"),
        env("PHLO_TEST_SNOWFLAKE_USER", "phlo"),
        SnowflakeAuth::Token(env("PHLO_TEST_SNOWFLAKE_TOKEN", "emulator")),
    );
    config.endpoint = env("PHLO_TEST_SNOWFLAKE_ENDPOINT", "http://127.0.0.1:8999");
    config.warehouse = std::env::var("PHLO_TEST_SNOWFLAKE_WAREHOUSE").ok();
    let adapter = Arc::new(SnowflakeAdapter::new(config).expect("adapter"));

    for sql in [
        "CREATE DATABASE IF NOT EXISTS phlo_e2e",
        "DROP SCHEMA IF EXISTS phlo_e2e.raw CASCADE",
        "DROP SCHEMA IF EXISTS phlo_e2e.analytics CASCADE",
        "CREATE SCHEMA phlo_e2e.raw",
        "CREATE TABLE phlo_e2e.raw.orders (id BIGINT, amount BIGINT, d DATE)",
        "INSERT INTO phlo_e2e.raw.orders VALUES (1, 10, '2026-09-09'), (2, 20, '2026-09-10')",
    ] {
        adapter.execute(sql).await.expect(sql);
    }

    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let first = workspace("");
    run(
        &adapter,
        &state,
        &first,
        Selection::all(&first),
        PlanOptions::default(),
    )
    .await;
    assert_eq!(
        rows(
            &adapter,
            "SELECT id, amount FROM phlo_e2e.analytics.shop__orders ORDER BY id"
        )
        .await,
        vec![vec!["1", "10"], vec!["2", "20"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT id FROM phlo_e2e.analytics.shop__big_orders ORDER BY id"
        )
        .await,
        vec![vec!["2"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT orders, amount FROM phlo_e2e.analytics.shop__summary"
        )
        .await,
        vec![vec!["2", "30"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT d, total FROM phlo_e2e.analytics.shop__daily ORDER BY d"
        )
        .await,
        vec![vec!["2026-09-09", "10"], vec!["2026-09-10", "20"]]
    );

    // Nothing changed: a second run builds nothing.
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &Selection::all(&first),
            None,
            &PlanOptions::default(),
        )
        .await
        .expect("plan");
    for model in &plan.models {
        assert_eq!(
            model.action,
            phlo_transform_engine::PlanAction::Skip,
            "{model:?}"
        );
    }

    // The source changes: the keyed model merges (update 2, insert 3).
    for sql in [
        "UPDATE phlo_e2e.raw.orders SET amount = 25 WHERE id = 2",
        "INSERT INTO phlo_e2e.raw.orders VALUES (3, 30, '2026-09-10')",
    ] {
        adapter.execute(sql).await.expect(sql);
    }
    let second = workspace("where true");
    run(
        &adapter,
        &state,
        &second,
        only(&second, "shop.orders"),
        PlanOptions::default(),
    )
    .await;
    assert_eq!(
        rows(
            &adapter,
            "SELECT id, amount FROM phlo_e2e.analytics.shop__orders ORDER BY id"
        )
        .await,
        vec![vec!["1", "10"], vec!["2", "25"], vec!["3", "30"]]
    );

    // One partition is rebuilt; the other keeps its old total.
    adapter
        .execute("INSERT INTO phlo_e2e.raw.orders VALUES (4, 100, '2026-09-09')")
        .await
        .expect("insert source");
    run(
        &adapter,
        &state,
        &second,
        only(&second, "shop.daily"),
        PlanOptions {
            partition: Some("2026-09-10".to_string()),
            ..PlanOptions::default()
        },
    )
    .await;
    assert_eq!(
        rows(
            &adapter,
            "SELECT d, total FROM phlo_e2e.analytics.shop__daily ORDER BY d"
        )
        .await,
        vec![vec!["2026-09-09", "10"], vec!["2026-09-10", "55"]]
    );

    // A full refresh rebuilds every partition.
    run(
        &adapter,
        &state,
        &second,
        only(&second, "shop.daily"),
        PlanOptions {
            full_refresh: true,
            ..PlanOptions::default()
        },
    )
    .await;
    assert_eq!(
        rows(
            &adapter,
            "SELECT d, total FROM phlo_e2e.analytics.shop__daily ORDER BY d"
        )
        .await,
        vec![vec!["2026-09-09", "110"], vec!["2026-09-10", "55"]]
    );

    // Column metadata comes back lower-case, in portable type names.
    let columns = adapter
        .relation_columns(&phlo_transform_core::Relation {
            catalog: Some("phlo_e2e".to_string()),
            schema: "analytics".to_string(),
            table: "shop__orders".to_string(),
        })
        .await
        .expect("columns");
    assert_eq!(columns[0].name, "id");
    assert_eq!(columns[0].data_type, "bigint");
}
