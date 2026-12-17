//! Live ClickHouse end-to-end test.
//!
//! Starts ClickHouse, then builds a view, a table, a keyed incremental model
//! (bootstrap, then delete-and-insert merge), single partitions of a
//! partition model and a full refresh, checking the rows each time. Ignored
//! by default.

use std::sync::Arc;
use std::time::Duration;

use testcontainers::core::IntoContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use phlo_transform_clickhouse::{ClickHouseAdapter, ClickHouseConfig};
use phlo_transform_core::{
    compile, Compilation, IncrementalStrategy, Materialization, ModelId, Selection, SemanticModel,
    SemanticProject, WorkspaceDefaults,
};
use phlo_transform_engine::{
    Adapter, ExecutionStatus, PlanOptions, Planner, RunOptions, RunResult, Runner, SqliteStateStore,
};

fn model(name: &str, sql: &str, materialization: Materialization) -> SemanticModel {
    let mut model = SemanticModel::in_memory(ModelId::parse(name).unwrap(), sql);
    model.config.materialization = materialization;
    model
}

fn workspace(source_filter: &str) -> Compilation {
    let mut orders = model(
        "shop.orders",
        &format!("select id, amount, d from raw.orders {source_filter}"),
        Materialization::Incremental,
    );
    orders.config.incremental = Some(IncrementalStrategy::Key {
        columns: vec!["id".to_string()],
    });
    let mut daily = model(
        "shop.daily",
        "select d, sum(amount) as total from raw.orders group by d",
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
        "select count(*) as orders, sum(amount) as amount from shop.orders",
        Materialization::Table,
    );
    let mut project = SemanticProject::in_memory(vec![orders, daily, big, summary]);
    project.defaults = WorkspaceDefaults {
        materialization: Materialization::Table,
        catalog: None,
        schema: Some("analytics".to_string()),
    };
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

async fn run(
    adapter: &Arc<ClickHouseAdapter>,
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

async fn rows(adapter: &ClickHouseAdapter, sql: &str) -> Vec<Vec<String>> {
    adapter.execute(sql).await.expect(sql).rows
}

fn only(compilation: &Compilation, name: &str) -> Selection {
    Selection::of(compilation, &[ModelId::parse(name).unwrap()])
}

#[tokio::test]
#[ignore = "requires Docker; run with --ignored"]
async fn models_build_on_clickhouse() {
    let clickhouse = GenericImage::new("clickhouse/clickhouse-server", "25.8")
        .with_exposed_port(8123.tcp())
        .with_env_var("CLICKHOUSE_USER", "phlo")
        .with_env_var("CLICKHOUSE_PASSWORD", "phlo-test")
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .expect("clickhouse");
    let port = clickhouse.get_host_port_ipv4(8123).await.expect("port");

    let mut config = ClickHouseConfig::new(format!("http://127.0.0.1:{port}"));
    config.user = "phlo".to_string();
    config.password = Some("phlo-test".to_string());
    let adapter = Arc::new(ClickHouseAdapter::new(config).expect("adapter"));

    // ClickHouse logs to files, not stdout, so wait by polling a query.
    for attempt in 0.. {
        match adapter.execute("SELECT 1").await {
            Ok(_) => break,
            Err(error) if attempt < 120 => {
                let _ = error;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(error) => panic!("clickhouse never answered: {error:?}"),
        }
    }
    for sql in [
        "CREATE DATABASE raw",
        "CREATE TABLE raw.orders (id Int64, amount Int64, d Date) ENGINE = MergeTree ORDER BY id",
        "INSERT INTO raw.orders VALUES (1, 10, '2026-09-09'), (2, 20, '2026-09-10')",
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
            "SELECT id, amount FROM analytics.shop__orders ORDER BY id"
        )
        .await,
        vec![vec!["1", "10"], vec!["2", "20"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT id FROM analytics.shop__big_orders ORDER BY id"
        )
        .await,
        vec![vec!["2"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT orders, amount FROM analytics.shop__summary"
        )
        .await,
        vec![vec!["2", "30"]]
    );
    assert_eq!(
        rows(
            &adapter,
            "SELECT toString(d), total FROM analytics.shop__daily ORDER BY d"
        )
        .await,
        vec![vec!["2026-09-09", "10"], vec!["2026-09-10", "20"]]
    );

    // The source changes: the keyed model merges (update 2, insert 3).
    adapter
        .execute(
            "ALTER TABLE raw.orders UPDATE amount = 25 WHERE id = 2 SETTINGS mutations_sync = 2",
        )
        .await
        .expect("update source");
    adapter
        .execute("INSERT INTO raw.orders VALUES (3, 30, '2026-09-10')")
        .await
        .expect("insert source");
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
            "SELECT id, amount FROM analytics.shop__orders ORDER BY id"
        )
        .await,
        vec![vec!["1", "10"], vec!["2", "25"], vec!["3", "30"]]
    );

    // One partition is rebuilt; the other keeps its old total.
    adapter
        .execute("INSERT INTO raw.orders VALUES (4, 100, '2026-09-09')")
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
            "SELECT toString(d), total FROM analytics.shop__daily ORDER BY d"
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
            "SELECT toString(d), total FROM analytics.shop__daily ORDER BY d"
        )
        .await,
        vec![vec!["2026-09-09", "110"], vec!["2026-09-10", "55"]]
    );

    // Column metadata comes back in portable names the planner compares.
    let columns = adapter
        .relation_columns(&phlo_transform_core::Relation {
            catalog: None,
            schema: "analytics".to_string(),
            table: "shop__orders".to_string(),
        })
        .await
        .expect("columns");
    assert_eq!(columns[0].data_type, "bigint");
}
