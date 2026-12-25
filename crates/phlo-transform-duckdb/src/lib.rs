//! An embedded DuckDB adapter — the zero-infrastructure execution path.
//!
//! The adapter runs an in-process DuckDB database, either in memory or backed
//! by a file (the CLI default is `.phlo/transform/local.duckdb`). It
//! implements the full [`Adapter`] contract: `MERGE` is emulated as
//! delete+insert so behaviour does not depend on the bundled DuckDB version.
//!
//! DuckDB's [`Connection`] is `Send` but not `Sync`, so calls are serialised
//! through a `Mutex` and run on the blocking pool.

use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use duckdb::types::ValueRef;
use duckdb::Connection;

use phlo_transform_core::Relation;
use phlo_transform_engine::{
    Adapter, AdapterError, CatalogRequest, CatalogStatus, ColumnInfo, QueryResult,
};

/// An `Adapter` backed by an embedded DuckDB database.
pub struct DuckDbAdapter {
    connection: Arc<Mutex<Connection>>,
}

impl DuckDbAdapter {
    /// Open a file-backed database, creating the file and parent directories.
    pub fn open(path: &Path) -> Result<Self, AdapterError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| {
                AdapterError::new(
                    "DUCKDB_OPEN",
                    format!("could not create {parent:?}: {error}"),
                )
            })?;
        }
        let connection = Connection::open(path)
            .map_err(|error| AdapterError::new("DUCKDB_OPEN", error.to_string()))?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    /// Open a transient in-memory database.
    pub fn in_memory() -> Result<Self, AdapterError> {
        let connection = Connection::open_in_memory()
            .map_err(|error| AdapterError::new("DUCKDB_OPEN", error.to_string()))?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    /// Run setup statements once on the open connection, before any model.
    ///
    /// Setup SQL is how a host attaches the database the models build into
    /// (for example `INSTALL ducklake; ATTACH 'ducklake:...' AS lake; USE lake`)
    /// and registers the credentials it needs. Errors name the setup step, not
    /// the statement text, because setup SQL can carry secrets.
    pub fn with_setup(self, sql: &str) -> Result<Self, AdapterError> {
        if sql.trim().is_empty() {
            return Ok(self);
        }
        {
            let connection = self
                .connection
                .lock()
                .map_err(|_| AdapterError::new("DUCKDB", "connection lock poisoned"))?;
            connection.execute_batch(sql).map_err(|error| {
                // Only DuckDB's error class ("Parser Error", "IO Error", ...):
                // the detail can quote tokens or URLs from the statement,
                // which may hold a credential.
                let text = error.to_string();
                let class = setup_error_class(&text);
                AdapterError::new(
                    "DUCKDB_SETUP",
                    format!(
                        "setup SQL failed ({class}); the detail is withheld because setup SQL can hold credentials"
                    ),
                )
            })?;
        }
        Ok(self)
    }

    /// Run a statement and collect all rows as strings.
    pub async fn run_sql(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        let connection = self.connection.clone();
        let sql = sql.to_string();
        tokio::task::spawn_blocking(move || {
            let connection = connection
                .lock()
                .map_err(|_| AdapterError::new("DUCKDB", "connection lock poisoned"))?;
            run_blocking(&connection, &sql)
        })
        .await
        .map_err(|error| AdapterError::new("DUCKDB", format!("task failed: {error}")))?
    }
}

impl DuckDbAdapter {
    /// Run statements as one: when one fails, none of them has happened.
    async fn run_transaction(&self, statements: &[String]) -> Result<QueryResult, AdapterError> {
        let sql = statements.join(";\n");
        let connection = self.connection.clone();
        tokio::task::spawn_blocking(move || {
            let connection = connection
                .lock()
                .map_err(|_| AdapterError::new("DUCKDB", "connection lock poisoned"))?;
            let outcome = connection.execute_batch(&format!("BEGIN;\n{sql};\nCOMMIT"));
            if outcome.is_err() {
                // Fails when it was the COMMIT that failed, which ends it as well.
                let _ = connection.execute_batch("ROLLBACK");
            }
            outcome
                .map(|()| no_rows())
                .map_err(|error| duck_error(&error))
        })
        .await
        .map_err(|error| AdapterError::new("DUCKDB", format!("task failed: {error}")))?
    }

    /// `CREATE OR REPLACE` a table or view, also over a relation of the other
    /// kind, which DuckDB refuses to replace.
    async fn create_or_replace(
        &self,
        kind: &str,
        other: &str,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let relation = relation.sql();
        let create = format!("CREATE OR REPLACE {kind} {relation} AS {sql}");
        match self.run_sql(&create).await {
            Err(error) if error.message.contains("trying to replace with type") => {
                self.run_transaction(&[format!("DROP {other} {relation}"), create])
                    .await
            }
            result => result,
        }
    }

    /// Replace the rows that have the same values in `columns` as a row of the
    /// query, NULL included, with the rows of the query.
    async fn replace_matching(
        &self,
        relation: &Relation,
        columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let relation = relation.sql();
        let names: Vec<String> = columns.iter().map(|column| quote(column)).collect();
        let same: Vec<String> = names
            .iter()
            .map(|name| format!("__phlo_old.{name} IS NOT DISTINCT FROM __phlo_new.{name}"))
            .collect();
        self.run_transaction(&[
            format!("CREATE OR REPLACE TEMP TABLE __phlo_rows AS {sql}"),
            format!(
                "DELETE FROM {relation} AS __phlo_old \
                 USING (SELECT DISTINCT {} FROM temp.__phlo_rows) AS __phlo_new WHERE {}",
                names.join(", "),
                same.join(" AND ")
            ),
            format!("INSERT INTO {relation} BY NAME SELECT * FROM temp.__phlo_rows"),
            "DROP TABLE temp.__phlo_rows".to_string(),
        ])
        .await
    }

    /// The last DuckLake snapshot that changed a table, or `None` for a relation
    /// that is not a DuckLake table. Moving its rows between files, which
    /// DuckLake's maintenance does, is not a change.
    async fn lake_snapshot(&self, relation: &Relation) -> Option<String> {
        let catalog = match &relation.catalog {
            Some(catalog) => literal(catalog),
            None => "current_database()".to_string(),
        };
        let lake = self
            .run_sql(&format!(
                "SELECT database_name FROM duckdb_databases() \
                 WHERE type = 'ducklake' AND lower(database_name) = lower({catalog})"
            ))
            .await
            .ok()?;
        let lake = lake.rows.first()?.first()?;
        let metadata = quote(&format!("__ducklake_metadata_{lake}"));
        let (schema, table) = (literal(&relation.schema), literal(&relation.table));
        let snapshot = self
            .run_sql(&format!(
                "SELECT max(snapshots.snapshot_id) \
                 FROM ducklake_snapshots({}) AS snapshots, \
                 unnest(map_entries(snapshots.changes)) AS changes(change), \
                 (SELECT t.table_id::VARCHAR AS id, s.schema_name || '.' || t.table_name AS name \
                  FROM {metadata}.ducklake_table t JOIN {metadata}.ducklake_schema s \
                  ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL \
                  WHERE t.end_snapshot IS NULL AND lower(t.table_name) = lower({table}) \
                  AND lower(s.schema_name) = lower({schema})) AS tab \
                 WHERE NOT regexp_matches(change.key, 'merge|rewrite|flush|compact') \
                 AND list_has_any(change.value, [tab.id, tab.name])",
                literal(lake)
            ))
            .await
            .ok()?;
        let snapshot = snapshot.rows.first()?.first()?;
        (snapshot != "NULL").then(|| snapshot.clone())
    }
}

fn no_rows() -> QueryResult {
    QueryResult {
        query_id: None,
        columns: Vec::new(),
        rows: Vec::new(),
        row_count: 0,
    }
}

fn run_blocking(connection: &Connection, sql: &str) -> Result<QueryResult, AdapterError> {
    let mut statement = match connection.prepare(sql) {
        Ok(statement) => statement,
        // `prepare` fails on multi-statement input; `execute_batch` runs it.
        Err(_) => {
            connection
                .execute_batch(sql)
                .map_err(|error| duck_error(&error))?;
            return Ok(no_rows());
        }
    };
    // In this crate version the result schema only exists once the statement
    // has been executed, so `query` must run before reading column metadata.
    let mut rows = match statement.query([]) {
        Ok(rows) => rows,
        Err(_) => {
            // DDL/DML may fail `query`; `execute_batch` runs them.
            drop(statement);
            connection
                .execute_batch(sql)
                .map_err(|error| duck_error(&error))?;
            return Ok(no_rows());
        }
    };
    let columns: Vec<String> = rows
        .as_ref()
        .map(|statement| statement.column_names())
        .unwrap_or_default();
    let mut out_rows = Vec::new();
    while let Some(row) = rows.next().map_err(|error| duck_error(&error))? {
        let mut values = Vec::with_capacity(columns.len().max(1));
        let mut index = 0usize;
        while let Ok(value) = row.get_ref(index) {
            values.push(value_to_string(value));
            index += 1;
        }
        out_rows.push(values);
    }
    Ok(QueryResult {
        query_id: None,
        columns,
        rows: out_rows.clone(),
        row_count: out_rows.len() as u64,
    })
}

fn duck_error(error: &duckdb::Error) -> AdapterError {
    let text = error.to_string();
    let code = if text.contains("does not exist")
        || text.contains("Catalog Error")
        || text.contains("not found")
    {
        "TABLE_NOT_FOUND"
    } else {
        "DUCKDB"
    };
    AdapterError::new(code, text)
}

fn quote(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn value_to_string(value: ValueRef) -> String {
    match value {
        ValueRef::Null => "NULL".to_string(),
        ValueRef::Boolean(v) => v.to_string(),
        ValueRef::TinyInt(v) => v.to_string(),
        ValueRef::SmallInt(v) => v.to_string(),
        ValueRef::Int(v) => v.to_string(),
        ValueRef::BigInt(v) => v.to_string(),
        ValueRef::HugeInt(v) => v.to_string(),
        ValueRef::UTinyInt(v) => v.to_string(),
        ValueRef::USmallInt(v) => v.to_string(),
        ValueRef::UInt(v) => v.to_string(),
        ValueRef::UBigInt(v) => v.to_string(),
        ValueRef::Float(v) => v.to_string(),
        ValueRef::Double(v) => v.to_string(),
        ValueRef::Decimal(v) => v.to_string(),
        ValueRef::Text(v) => String::from_utf8_lossy(v).to_string(),
        ValueRef::Blob(v) => format!("{v:?}"),
        ValueRef::Date32(days) => duckdb_date(days),
        ValueRef::Time64(unit, v) => duckdb_time(unit, v),
        ValueRef::Timestamp(unit, v) => duckdb_timestamp(unit, v),
        other => format!("{other:?}"),
    }
}

/// Days since 1970-01-01 → `YYYY-MM-DD`.
fn duckdb_date(days: i32) -> String {
    let epoch = time::OffsetDateTime::UNIX_EPOCH + time::Duration::days(days as i64);
    epoch
        .format(&time::format_description::well_known::Iso8601::DATE)
        .unwrap_or_else(|_| days.to_string())
}

fn duckdb_duration(unit: duckdb::types::TimeUnit, value: i64) -> time::Duration {
    match unit {
        duckdb::types::TimeUnit::Second => time::Duration::seconds(value),
        duckdb::types::TimeUnit::Millisecond => time::Duration::milliseconds(value),
        duckdb::types::TimeUnit::Microsecond => time::Duration::microseconds(value),
        duckdb::types::TimeUnit::Nanosecond => time::Duration::nanoseconds(value),
    }
}

/// Count of `unit` since midnight → `HH:MM:SS[.ffffff]`, a valid SQL literal.
fn duckdb_time(unit: duckdb::types::TimeUnit, value: i64) -> String {
    let time = (time::OffsetDateTime::UNIX_EPOCH + duckdb_duration(unit, value)).time();
    time.format(&time::macros::format_description!(
        "[hour]:[minute]:[second].[subsecond digits:6]"
    ))
    .unwrap_or_else(|_| value.to_string())
}

/// Count of `unit` since 1970-01-01 → `YYYY-MM-DD HH:MM:SS[.ffffff]`, a valid
/// SQL timestamp literal.
fn duckdb_timestamp(unit: duckdb::types::TimeUnit, value: i64) -> String {
    let datetime = time::OffsetDateTime::UNIX_EPOCH + duckdb_duration(unit, value);
    datetime
        .format(&time::macros::format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:6]"
        ))
        .unwrap_or_else(|_| value.to_string())
}

#[async_trait]
impl Adapter for DuckDbAdapter {
    fn name(&self) -> &str {
        "duckdb"
    }

    async fn relation_exists(&self, relation: &Relation) -> Result<bool, AdapterError> {
        match self
            .run_sql(&format!("SELECT 1 FROM {} LIMIT 0", relation.sql()))
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if error.code == "TABLE_NOT_FOUND" => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn execute(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        self.run_sql(sql).await
    }

    async fn create_or_replace_view(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.create_or_replace("VIEW", "TABLE", relation, sql).await
    }

    async fn create_or_replace_table(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.create_or_replace("TABLE", "VIEW", relation, sql).await
    }

    /// `BY NAME`: the table keeps the column order it was created with, which
    /// need not be the query's order any more.
    async fn append(&self, relation: &Relation, sql: &str) -> Result<QueryResult, AdapterError> {
        self.run_sql(&format!("INSERT INTO {} BY NAME {sql}", relation.sql()))
            .await
    }

    /// Merge is emulated as delete-then-insert on the key columns, which works
    /// on every DuckDB version without relying on `MERGE INTO` support.
    async fn merge(
        &self,
        relation: &Relation,
        key_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        if key_columns.is_empty() {
            return self.append(relation, sql).await;
        }
        self.replace_matching(relation, key_columns, sql).await
    }

    async fn replace_partitions(
        &self,
        relation: &Relation,
        partition_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.replace_matching(relation, partition_columns, sql)
            .await
    }

    async fn cancel(&self, _query_id: &str) -> Result<(), AdapterError> {
        // In-process execution has no remote query to cancel; the engine's
        // cooperative cancellation handle covers DuckDB runs.
        Ok(())
    }

    async fn relation_columns(&self, relation: &Relation) -> Result<Vec<ColumnInfo>, AdapterError> {
        let result = match self.run_sql(&format!("DESCRIBE {}", relation.sql())).await {
            Ok(result) => result,
            // A missing relation is "no columns", not an adapter failure —
            // callers use emptiness to mean "unresolvable".
            Err(error) if error.code == "TABLE_NOT_FOUND" => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        Ok(result
            .rows
            .into_iter()
            .filter_map(|row| {
                let name = row.first()?.clone();
                let data_type = row.get(1).cloned().unwrap_or_default();
                let nullable = row
                    .get(2)
                    .map(|null| null.eq_ignore_ascii_case("YES"))
                    .unwrap_or(true);
                Some(ColumnInfo {
                    name,
                    data_type,
                    nullable,
                })
            })
            .collect())
    }

    async fn ensure_catalog(
        &self,
        _request: &CatalogRequest,
    ) -> Result<CatalogStatus, AdapterError> {
        // DuckDB has no Nessie catalog provisioning — the catalog the plan
        // retargets to is whatever the caller pinned via the catalog
        // override, and nothing here can verify its ref binding.
        Ok(CatalogStatus::Unmanaged)
    }

    async fn ensure_schema(&self, relation: &Relation) -> Result<(), AdapterError> {
        let schema = match &relation.catalog {
            Some(catalog) => format!("{}.{}", quote(catalog), quote(&relation.schema)),
            None => quote(&relation.schema),
        };
        self.run_sql(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"))
            .await?;
        Ok(())
    }

    async fn source_state(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        let columns = self.relation_columns(relation).await?;
        if columns.is_empty() {
            return Ok(None);
        }
        let mut parts: Vec<String> = columns
            .iter()
            .map(|column| format!("{}:{}", column.name, column.data_type))
            .collect();
        if let Some(snapshot) = self.lake_snapshot(relation).await {
            return Ok(Some(format!("snapshot:{snapshot}:{}", fingerprint(parts))));
        }
        // A DuckDB file keeps no history, so the rows themselves are the state.
        // The sum of their hashes does not depend on their order.
        let rows = self
            .run_sql(&format!(
                "SELECT count(*), sum(hash(__phlo_row)) FROM {} AS __phlo_row",
                relation.sql()
            ))
            .await?;
        parts.extend(rows.rows.into_iter().flatten());
        Ok(Some(format!("schema:{}", fingerprint(parts))))
    }

    async fn partition_counts(
        &self,
        _relation: &Relation,
        _partition_columns: &[String],
    ) -> Result<Option<Vec<(String, i64)>>, AdapterError> {
        Ok(None)
    }

    async fn load_csv(
        &self,
        relation: &Relation,
        path: &std::path::Path,
    ) -> Result<QueryResult, AdapterError> {
        let escaped = path.display().to_string().replace('\'', "''");
        self.run_sql(&format!(
            "CREATE OR REPLACE TABLE {} AS SELECT * FROM read_csv_auto('{escaped}', header = true)",
            relation.sql()
        ))
        .await
    }
}

/// Deterministic FNV-1a fingerprint of a sequence of strings.
fn fingerprint<I, S>(parts: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut hash: u64 = 0xcbf29ce484222325;
    for part in parts {
        for byte in part.as_ref().bytes().chain(std::iter::once(b'\n')) {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    format!("{hash:016x}")
}

/// DuckDB's error class, such as "Parser Error", or "error" when the text
/// does not start with one. Never returns statement text.
fn setup_error_class(text: &str) -> &str {
    match text.split_once(':') {
        Some((class, _))
            if class.ends_with("Error")
                && class.len() <= 40
                && class.chars().all(|c| c.is_ascii_alphabetic() || c == ' ') =>
        {
            class
        }
        _ => "error",
    }
}
