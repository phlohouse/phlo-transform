//! Adapter contract tests against in-memory DuckDB.

use phlo_transform_core::Relation;
use phlo_transform_duckdb::DuckDbAdapter;
use phlo_transform_engine::Adapter;

fn rel(schema: &str, table: &str) -> Relation {
    Relation {
        catalog: None,
        schema: schema.to_string(),
        table: table.to_string(),
    }
}

#[tokio::test]
async fn create_table_and_view() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "items");
    adapter.ensure_schema(&table).await.expect("schema");
    adapter
        .create_or_replace_table(
            &table,
            "select 1 as id, 'a' as kind union all select 2, 'b'",
        )
        .await
        .expect("create table");
    assert!(adapter.relation_exists(&table).await.expect("exists"));

    let view = rel("main", "item_view");
    adapter
        .create_or_replace_view(&view, "select * from main.items where id = 1")
        .await
        .expect("create view");
    let result = adapter
        .execute("select count(*) as n from main.item_view")
        .await
        .expect("select");
    assert_eq!(result.rows[0][0], "1");
}

#[tokio::test]
async fn merge_upserts_by_key() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "t");
    adapter
        .create_or_replace_table(
            &table,
            "select 1 as id, 'old' as v union all select 2, 'keep'",
        )
        .await
        .expect("create");
    adapter
        .merge(
            &table,
            &["id".to_string()],
            "select 1 as id, 'new' as v union all select 3, 'ins'",
        )
        .await
        .expect("merge");
    let result = adapter
        .execute("select v from main.t order by id")
        .await
        .expect("select");
    let values: Vec<&str> = result.rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(values, ["new", "keep", "ins"]);
}

#[tokio::test]
async fn append_and_partitions() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "events");
    adapter
        .create_or_replace_table(
            &table,
            "select 1 as id, date '2024-01-01' as d union all select 2, date '2024-01-02'",
        )
        .await
        .expect("create");
    adapter
        .replace_partitions(
            &table,
            &["d".to_string()],
            "select 3 as id, date '2024-01-02' as d union all select 4, date '2024-01-03'",
        )
        .await
        .expect("replace partitions");
    let result = adapter
        .execute("select id from main.events order by id")
        .await
        .expect("select");
    let ids: Vec<&str> = result.rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(ids, ["1", "3", "4"]);
}

#[tokio::test]
async fn relation_columns_and_state() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "src");
    adapter
        .create_or_replace_table(&table, "select 1 as id, 'x'::varchar as name")
        .await
        .expect("create");
    let columns = adapter.relation_columns(&table).await.expect("columns");
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name, "id");
    assert!(adapter
        .source_state(&table)
        .await
        .expect("state")
        .is_some_and(|s| s.starts_with("schema:")));
    assert!(adapter
        .partition_counts(&table, &[])
        .await
        .expect("pc")
        .is_none());
}

#[tokio::test]
async fn file_backed_database_persists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("local.duckdb");
    let table = rel("main", "persisted");
    {
        let adapter = DuckDbAdapter::open(&path).expect("open");
        adapter
            .create_or_replace_table(&table, "select 42 as answer")
            .await
            .expect("create");
    }
    let adapter = DuckDbAdapter::open(&path).expect("reopen");
    let result = adapter
        .execute("select answer from main.persisted")
        .await
        .expect("select");
    assert_eq!(result.rows[0][0], "42");
}

#[tokio::test]
async fn setup_sql_attaches_a_database_models_build_into() {
    let dir = tempfile::tempdir().expect("tempdir");
    let attached = dir.path().join("lake.duckdb");
    let setup = format!(
        "ATTACH '{}' AS lake; USE lake;",
        attached.display().to_string().replace('\'', "''")
    );
    let adapter = DuckDbAdapter::in_memory()
        .expect("open")
        .with_setup(&setup)
        .expect("setup");
    let table = rel("marts", "items");
    adapter.ensure_schema(&table).await.expect("schema");
    adapter
        .create_or_replace_table(&table, "select 1 as id")
        .await
        .expect("create table");
    let result = adapter
        .execute("select count(*) from lake.marts.items")
        .await
        .expect("select through the attached catalogue");
    assert_eq!(result.rows[0][0], "1");
}

#[tokio::test]
async fn failing_setup_sql_does_not_echo_the_statement() {
    let error = DuckDbAdapter::in_memory()
        .expect("open")
        .with_setup("CREATE SECRET s (TYPE s3, SECRET hunter2 hunter2)")
        .err()
        .expect("setup fails");
    assert_eq!(error.code, "DUCKDB_SETUP");
    assert!(error.message.contains("Parser Error"), "{}", error.message);
    assert!(!error.message.contains("hunter2"), "{}", error.message);
}

async fn rows(adapter: &DuckDbAdapter, sql: &str) -> Vec<String> {
    let result = adapter.execute(sql).await.expect("select");
    result.rows.iter().map(|row| row.join(" ")).collect()
}

/// The query's columns can come in another order than the table's.
#[tokio::test]
async fn writes_into_a_table_go_by_column_name() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "t");
    adapter
        .create_or_replace_table(&table, "select 1 as a, 10 as b, 100 as c")
        .await
        .expect("create");
    adapter
        .append(&table, "select 20 as b, 2 as a, 200 as c")
        .await
        .expect("append");
    adapter
        .merge(&table, &["a".into()], "select 300 as c, 30 as b, 1 as a")
        .await
        .expect("merge");
    adapter
        .replace_partitions(&table, &["b".into()], "select 20 as b, 400 as c, 4 as a")
        .await
        .expect("partitions");
    assert_eq!(
        rows(&adapter, "from main.t order by a").await,
        ["1 30 300", "4 20 400"]
    );
}

#[tokio::test]
async fn a_failed_merge_leaves_the_table_as_it_was() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "t");
    adapter
        .create_or_replace_table(&table, "select 1 as id, 5 as v")
        .await
        .expect("create");
    let error = adapter
        .merge(&table, &["id".into()], "select 1 as id, 'x' as v")
        .await
        .expect_err("a word is no number");
    assert!(error.message.contains("Conversion Error"), "{error:?}");
    adapter
        .merge(&table, &["id".into()], "select 1 as id, 6 as v, 0 as w")
        .await
        .expect_err("no such column");
    assert_eq!(rows(&adapter, "from main.t").await, ["1 5"]);
}

#[tokio::test]
async fn the_null_partition_is_replaced_too() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let table = rel("main", "t");
    let sql = "select 1 as id, null::date as d union all select 2, date '2026-01-01'";
    adapter
        .create_or_replace_table(&table, sql)
        .await
        .expect("create");
    adapter
        .replace_partitions(&table, &["d".into()], sql)
        .await
        .expect("replace");
    assert_eq!(rows(&adapter, "select count(*) from main.t").await, ["2"]);
}

#[tokio::test]
async fn a_view_can_become_a_table_and_a_table_a_view() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    let relation = rel("main", "t");
    adapter
        .create_or_replace_table(&relation, "select 1 as a")
        .await
        .expect("table");
    adapter
        .create_or_replace_view(&relation, "select nope")
        .await
        .expect_err("no such column");
    assert_eq!(rows(&adapter, "from main.t").await, ["1"]);
    adapter
        .create_or_replace_view(&relation, "select 2 as a")
        .await
        .expect("view");
    assert_eq!(rows(&adapter, "from main.t").await, ["2"]);
    adapter
        .create_or_replace_table(&relation, "select 3 as a")
        .await
        .expect("table again");
    assert_eq!(rows(&adapter, "from main.t").await, ["3"]);
}

#[tokio::test]
async fn an_update_in_place_changes_the_state() {
    let adapter = DuckDbAdapter::in_memory().expect("open");
    // A name that has to be quoted.
    let table = rel("main", "order");
    adapter
        .create_or_replace_table(&table, "select 1 as id, 5 as v union all select 2, 6")
        .await
        .expect("create");
    let before = adapter.source_state(&table).await.expect("state");
    assert!(before.is_some());
    adapter
        .execute("create or replace table main.\"order\" as from main.\"order\" order by id desc")
        .await
        .expect("sort");
    assert_eq!(adapter.source_state(&table).await.expect("state"), before);
    adapter
        .execute("update main.\"order\" set v = 7 where id = 1")
        .await
        .expect("update");
    assert_ne!(adapter.source_state(&table).await.expect("state"), before);
}
