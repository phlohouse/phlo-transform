//! ClickHouse adapter, over the HTTP interface
//! (<https://clickhouse.com/docs/interfaces/http>).
//!
//! ClickHouse has databases, not catalogs: a model's schema is its database
//! and a target that names a catalog is refused. Tables are built as
//! `MergeTree` tables. ClickHouse has no `MERGE`, so keyed and partition
//! incremental models delete the matching rows (a lightweight `DELETE`) and
//! insert the new ones; the two statements are not one transaction, the
//! same trade-off the Trino adapter makes for partition replacement.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use phlo_transform_core::Relation;
use phlo_transform_engine::{
    Adapter, AdapterError, CatalogRequest, CatalogStatus, ColumnInfo, QueryResult,
};

/// Configuration for a ClickHouse connection.
#[derive(Clone, Debug)]
pub struct ClickHouseConfig {
    /// HTTP endpoint, e.g. `http://localhost:8123`.
    pub endpoint: String,
    pub user: String,
    pub password: Option<String>,
    /// The session's default database, for unqualified names in model SQL.
    pub database: Option<String>,
    pub timeout: Duration,
}

impl ClickHouseConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            user: "default".to_string(),
            password: None,
            database: None,
            timeout: Duration::from_secs(300),
        }
    }
}

/// A ClickHouse-backed adapter.
pub struct ClickHouseAdapter {
    client: reqwest::Client,
    config: ClickHouseConfig,
    /// Query ids executing through this adapter instance, for cancellation.
    in_flight: Arc<Mutex<BTreeSet<String>>>,
}

#[derive(Debug, Deserialize)]
struct CompactResponse {
    #[serde(default)]
    meta: Vec<CompactColumn>,
    #[serde(default)]
    data: Vec<Vec<Value>>,
}

#[derive(Debug, Deserialize)]
struct CompactColumn {
    name: String,
}

impl ClickHouseAdapter {
    pub fn new(config: ClickHouseConfig) -> Result<Self, AdapterError> {
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|error| AdapterError::new("CLICKHOUSE_CLIENT", error.to_string()))?;
        Ok(Self {
            client,
            config,
            in_flight: Arc::new(Mutex::new(BTreeSet::new())),
        })
    }

    /// Run one statement. Results come back as `JSONCompact`.
    pub async fn run(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        let query_id = uuid::Uuid::new_v4().to_string();
        let mut params = vec![
            ("query_id", query_id.clone()),
            ("default_format", "JSONCompact".to_string()),
            // Wait for lightweight deletes so the insert that follows sees
            // the rows gone.
            ("lightweight_deletes_sync", "2".to_string()),
        ];
        if let Some(database) = &self.config.database {
            params.push(("database", database.clone()));
        }
        let query = serde_urlencoded::to_string(&params).map_err(|error| {
            AdapterError::new("CLICKHOUSE_CLIENT", format!("query parameters: {error}"))
        })?;
        let mut request = self
            .client
            .post(format!("{}/?{query}", self.config.endpoint))
            .header("X-ClickHouse-User", &self.config.user)
            .body(sql.to_string());
        if let Some(password) = &self.config.password {
            request = request.header("X-ClickHouse-Key", password);
        }
        if let Ok(mut set) = self.in_flight.lock() {
            set.insert(query_id.clone());
        }
        let outcome = self.send(request).await;
        if let Ok(mut set) = self.in_flight.lock() {
            set.remove(&query_id);
        }
        let body = outcome?;
        let (columns, rows) = if body.trim().is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let payload: CompactResponse = serde_json::from_str(&body).map_err(|error| {
                AdapterError::new(
                    "CLICKHOUSE_RESPONSE",
                    format!("unreadable ClickHouse response: {error}"),
                )
            })?;
            (
                payload.meta.into_iter().map(|column| column.name).collect(),
                payload
                    .data
                    .into_iter()
                    .map(|row| row.into_iter().map(value_to_string).collect())
                    .collect::<Vec<Vec<String>>>(),
            )
        };
        Ok(QueryResult {
            query_id: Some(query_id),
            columns,
            row_count: rows.len() as u64,
            rows,
        })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<String, AdapterError> {
        let response = request.send().await.map_err(|error| {
            AdapterError::new("CLICKHOUSE_TRANSPORT", error.to_string()).retryable()
        })?;
        let status = response.status();
        let body = response.text().await.map_err(|error| {
            AdapterError::new("CLICKHOUSE_TRANSPORT", error.to_string()).retryable()
        })?;
        if status.is_success() {
            return Ok(body);
        }
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            return Err(AdapterError::new(
                "CLICKHOUSE_AUTH",
                "authentication was rejected by the ClickHouse server",
            ));
        }
        Err(server_error(status, &body))
    }

    /// `database.table`, quoted. ClickHouse has no catalogs.
    fn target(&self, relation: &Relation) -> Result<String, AdapterError> {
        no_catalog(relation)?;
        Ok(relation.sql())
    }

    async fn insert_columns(
        &self,
        relation: &Relation,
        target: &str,
    ) -> Result<String, AdapterError> {
        let columns = self.relation_columns(relation).await?;
        if columns.is_empty() {
            return Err(AdapterError::new(
                "CLICKHOUSE_COLUMNS",
                format!("cannot write into {target}: relation columns are unknown"),
            ));
        }
        Ok(columns
            .iter()
            .map(|column| quote(&column.name))
            .collect::<Vec<_>>()
            .join(", "))
    }

    /// `CREATE OR REPLACE` only replaces an object of the same kind: drop a
    /// view before building a table there (`table` true), or a table before
    /// building a view.
    async fn drop_other_kind(
        &self,
        relation: &Relation,
        target: &str,
        table: bool,
    ) -> Result<(), AdapterError> {
        let result = self
            .run(&format!(
                "SELECT engine FROM system.tables WHERE database = {} AND name = {}",
                literal(&relation.schema),
                literal(&relation.table)
            ))
            .await?;
        let Some(engine) = result.rows.first().and_then(|row| row.first()) else {
            return Ok(());
        };
        let is_view = engine == "View";
        if table && is_view {
            self.run(&format!("DROP VIEW {target}")).await?;
        } else if !table && !is_view {
            self.run(&format!("DROP TABLE {target}")).await?;
        }
        Ok(())
    }

    /// Delete the rows whose `columns` match the source, then insert the
    /// source: the shared shape of keyed merges and partition replacement.
    async fn delete_then_insert(
        &self,
        relation: &Relation,
        columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let target = self.target(relation)?;
        let insert = self.insert_columns(relation, &target).await?;
        let matched = columns
            .iter()
            .map(|column| quote(column))
            .collect::<Vec<_>>()
            .join(", ");
        self.run(&format!(
            "DELETE FROM {target} WHERE ({matched}) IN \
             (SELECT {matched} FROM ({sql}) AS __phlo_src)"
        ))
        .await?;
        self.run(&format!(
            "INSERT INTO {target} ({insert}) SELECT {insert} FROM ({sql}) AS __phlo_src"
        ))
        .await
    }
}

#[async_trait]
impl Adapter for ClickHouseAdapter {
    fn name(&self) -> &str {
        "clickhouse"
    }

    async fn relation_exists(&self, relation: &Relation) -> Result<bool, AdapterError> {
        no_catalog(relation)?;
        let result = self
            .run(&format!(
                "SELECT count() FROM system.tables WHERE database = {} AND name = {}",
                literal(&relation.schema),
                literal(&relation.table)
            ))
            .await?;
        Ok(result
            .rows
            .first()
            .and_then(|row| row.first())
            .is_some_and(|count| count != "0"))
    }

    async fn execute(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        self.run(sql).await
    }

    async fn create_or_replace_view(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let target = self.target(relation)?;
        self.drop_other_kind(relation, &target, false).await?;
        self.run(&format!("CREATE OR REPLACE VIEW {target} AS {sql}"))
            .await
    }

    async fn create_or_replace_table(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let target = self.target(relation)?;
        // A view under the same name blocks `CREATE OR REPLACE TABLE`.
        self.drop_other_kind(relation, &target, true).await?;
        self.run(&format!(
            "CREATE OR REPLACE TABLE {target} ENGINE = MergeTree ORDER BY tuple() AS {sql}"
        ))
        .await
    }

    async fn append(&self, relation: &Relation, sql: &str) -> Result<QueryResult, AdapterError> {
        let target = self.target(relation)?;
        let insert = self.insert_columns(relation, &target).await?;
        self.run(&format!(
            "INSERT INTO {target} ({insert}) SELECT {insert} FROM ({sql}) AS __phlo_src"
        ))
        .await
    }

    async fn merge(
        &self,
        relation: &Relation,
        key_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.delete_then_insert(relation, key_columns, sql).await
    }

    async fn replace_partitions(
        &self,
        relation: &Relation,
        partition_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.delete_then_insert(relation, partition_columns, sql)
            .await
    }

    async fn cancel(&self, query_id: &str) -> Result<(), AdapterError> {
        self.run(&format!(
            "KILL QUERY WHERE query_id = {} ASYNC",
            literal(query_id)
        ))
        .await?;
        Ok(())
    }

    fn track_attempt(&self) -> Option<Arc<dyn Adapter>> {
        Some(Arc::new(Self {
            client: self.client.clone(),
            config: self.config.clone(),
            in_flight: Arc::new(Mutex::new(BTreeSet::new())),
        }))
    }

    fn in_flight_queries(&self) -> Vec<String> {
        self.in_flight
            .lock()
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    async fn relation_columns(&self, relation: &Relation) -> Result<Vec<ColumnInfo>, AdapterError> {
        no_catalog(relation)?;
        let result = self
            .run(&format!(
                "SELECT name, type FROM system.columns \
                 WHERE database = {} AND table = {} ORDER BY position",
                literal(&relation.schema),
                literal(&relation.table)
            ))
            .await?;
        if result.rows.is_empty() {
            return Err(AdapterError::new(
                "TABLE_NOT_FOUND",
                format!("{} does not exist", relation.display()),
            ));
        }
        Ok(result
            .rows
            .into_iter()
            .filter_map(|row| {
                let name = row.first()?.clone();
                let native = row.get(1).cloned().unwrap_or_default();
                Some(ColumnInfo {
                    name,
                    nullable: native.starts_with("Nullable("),
                    data_type: portable_type(&native),
                })
            })
            .collect())
    }

    async fn ensure_catalog(
        &self,
        _request: &CatalogRequest,
    ) -> Result<CatalogStatus, AdapterError> {
        // ClickHouse has no catalogs to provision.
        Ok(CatalogStatus::Unmanaged)
    }

    async fn ensure_schema(&self, relation: &Relation) -> Result<(), AdapterError> {
        no_catalog(relation)?;
        self.run(&format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            quote(&relation.schema)
        ))
        .await?;
        Ok(())
    }

    /// The active parts' row count and newest modification time, plus a
    /// schema fingerprint: every insert, delete or mutation writes a new
    /// part, so a changed source is observable. Views have no parts and
    /// fall back to the schema alone.
    async fn source_state(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        let Ok(columns) = self.relation_columns(relation).await else {
            return Ok(None);
        };
        let mut parts: Vec<String> = columns
            .iter()
            .map(|column| format!("{}:{}", column.name, column.data_type))
            .collect();
        let result = self
            .run(&format!(
                "SELECT sum(rows), max(modification_time), count() FROM system.parts \
                 WHERE active AND database = {} AND table = {}",
                literal(&relation.schema),
                literal(&relation.table)
            ))
            .await?;
        if let Some(row) = result.rows.first() {
            parts.push(format!("parts:{}", row.join("/")));
        }
        Ok(Some(format!("clickhouse:{}", fingerprint(parts))))
    }

    async fn partition_counts(
        &self,
        _relation: &Relation,
        _partition_columns: &[String],
    ) -> Result<Option<Vec<(String, i64)>>, AdapterError> {
        Ok(None)
    }

    /// Seeds are small reference inputs: infer a type per column, create a
    /// `MergeTree` table, then insert in batches.
    async fn load_csv(
        &self,
        relation: &Relation,
        path: &Path,
    ) -> Result<QueryResult, AdapterError> {
        let target = self.target(relation)?;
        let text = std::fs::read_to_string(path)
            .map_err(|error| AdapterError::new("SEED_IO", error.to_string()))?;
        let mut lines = text.lines().filter(|line| !line.trim().is_empty());
        let headers: Vec<String> = lines.next().map(split_csv).ok_or_else(|| {
            AdapterError::new("SEED_IO", format!("{} has no header row", path.display()))
        })?;
        let rows: Vec<Vec<String>> = lines.map(split_csv).collect();
        let types: Vec<&str> = (0..headers.len())
            .map(|index| infer_type(rows.iter().filter_map(|row| row.get(index))))
            .collect();
        let columns = headers
            .iter()
            .zip(&types)
            .map(|(name, data_type)| format!("{} Nullable({data_type})", quote(name)))
            .collect::<Vec<_>>()
            .join(", ");
        self.drop_other_kind(relation, &target, true).await?;
        self.run(&format!(
            "CREATE OR REPLACE TABLE {target} ({columns}) ENGINE = MergeTree ORDER BY tuple()"
        ))
        .await?;
        let mut inserted = 0u64;
        for batch in rows.chunks(500) {
            let values = batch
                .iter()
                .map(|row| {
                    let fields = types
                        .iter()
                        .enumerate()
                        .map(|(index, data_type)| csv_literal(row.get(index), data_type))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("({fields})")
                })
                .collect::<Vec<_>>()
                .join(", ");
            self.run(&format!("INSERT INTO {target} VALUES {values}"))
                .await?;
            inserted += batch.len() as u64;
        }
        Ok(QueryResult {
            row_count: inserted,
            ..Default::default()
        })
    }
}

fn no_catalog(relation: &Relation) -> Result<(), AdapterError> {
    match &relation.catalog {
        None => Ok(()),
        Some(catalog) => Err(AdapterError::new(
            "CLICKHOUSE_CATALOG",
            format!(
                "ClickHouse has databases, not catalogs: {} names catalog `{catalog}`; \
                 leave the workspace's default catalog unset and use the schema as the database",
                relation.display()
            ),
        )),
    }
}

/// A server error: ClickHouse answers `Code: <n>. DB::Exception: ...`.
fn server_error(status: reqwest::StatusCode, body: &str) -> AdapterError {
    // With a JSON output format ClickHouse wraps the error in the result
    // document's `exception` field; otherwise the body is the plain text.
    let exception = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|document| document.get("exception")?.as_str().map(str::to_string));
    let message = exception.as_deref().unwrap_or(body).trim();
    let code = message
        .strip_prefix("Code: ")
        .and_then(|rest| rest.split('.').next())
        .and_then(|code| code.trim().parse::<u32>().ok());
    let adapter_error = AdapterError::new(
        match code {
            Some(code) => format!("CLICKHOUSE_{code}"),
            None => format!("CLICKHOUSE_HTTP_{}", status.as_u16()),
        },
        if message.is_empty() {
            format!("ClickHouse returned HTTP {status}")
        } else {
            message.to_string()
        },
    );
    // Server overload and timeouts can succeed on a retry: 159 timeout,
    // 202 too many simultaneous queries, 209 socket timeout, 210 network
    // error, 241 memory limit (another query may free it), 252 too many
    // parts (merges catch up).
    match code {
        Some(159 | 202 | 209 | 210 | 241 | 252) => adapter_error.retryable(),
        _ if status.is_server_error() && code.is_none() => adapter_error.retryable(),
        _ => adapter_error,
    }
}

/// The ClickHouse type as the portable (Trino-style) name the planner's
/// schema comparison understands: wrappers dropped, widths named.
pub fn portable_type(native: &str) -> String {
    let mut native = native.trim();
    loop {
        let unwrapped = ["Nullable(", "LowCardinality("]
            .iter()
            .find_map(|wrapper| native.strip_prefix(wrapper))
            .and_then(|inner| inner.strip_suffix(')'));
        match unwrapped {
            Some(inner) => native = inner.trim(),
            None => break,
        }
    }
    let base = native.split('(').next().unwrap_or(native);
    match base {
        "Bool" => "boolean".to_string(),
        "Int8" | "UInt8" => "tinyint".to_string(),
        "Int16" | "UInt16" => "smallint".to_string(),
        "Int32" | "UInt32" => "integer".to_string(),
        "Int64" | "UInt64" => "bigint".to_string(),
        "Float32" => "real".to_string(),
        "Float64" => "double".to_string(),
        "Decimal" | "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" => {
            native.to_lowercase()
        }
        "String" | "FixedString" | "UUID" | "Enum8" | "Enum16" => "varchar".to_string(),
        "Date" | "Date32" => "date".to_string(),
        "DateTime" | "DateTime64" => "timestamp".to_string(),
        _ => native.to_string(),
    }
}

fn quote(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

/// A ClickHouse string literal: backslashes escape in ClickHouse strings,
/// so both `\` and `'` are escaped.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn value_to_string(value: Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::String(value) => value,
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        other => other.to_string(),
    }
}

fn fingerprint(parts: impl IntoIterator<Item = String>) -> String {
    // FNV-1a: stable across processes and toolchains, unlike `DefaultHasher`.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for byte in part.bytes().chain(std::iter::once(0)) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{hash:016x}")
}

/// Split one CSV line, honouring double-quoted fields.
fn split_csv(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' if quoted && chars.peek() == Some(&'"') => {
                field.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            ',' if !quoted => fields.push(std::mem::take(&mut field)),
            _ => field.push(ch),
        }
    }
    fields.push(field);
    fields
}

fn infer_type<'a>(values: impl Iterator<Item = &'a String>) -> &'static str {
    let values: Vec<&String> = values.filter(|value| !value.is_empty()).collect();
    if values.is_empty() {
        return "String";
    }
    if values.iter().all(|value| value.parse::<i64>().is_ok()) {
        "Int64"
    } else if values.iter().all(|value| value.parse::<f64>().is_ok()) {
        "Float64"
    } else if values
        .iter()
        .all(|value| matches!(value.to_ascii_lowercase().as_str(), "true" | "false"))
    {
        "Bool"
    } else {
        "String"
    }
}

fn csv_literal(value: Option<&String>, data_type: &str) -> String {
    match value {
        None => "NULL".to_string(),
        Some(value) if value.is_empty() => "NULL".to_string(),
        Some(value) if data_type == "String" => literal(value),
        Some(value) if data_type == "Bool" => value.to_ascii_lowercase(),
        Some(value) => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_types_unwrap_and_name_widths() {
        assert_eq!(portable_type("Nullable(Int64)"), "bigint");
        assert_eq!(portable_type("LowCardinality(Nullable(String))"), "varchar");
        assert_eq!(portable_type("DateTime64(3, 'UTC')"), "timestamp");
        assert_eq!(portable_type("Decimal(18, 2)"), "decimal(18, 2)");
        assert_eq!(portable_type("Date32"), "date");
        assert_eq!(portable_type("Array(String)"), "Array(String)");
    }

    #[test]
    fn literals_escape_backslashes_and_quotes() {
        assert_eq!(literal("it's"), "'it\\'s'");
        assert_eq!(literal("a\\b"), "'a\\\\b'");
    }

    #[test]
    fn server_errors_keep_the_clickhouse_code() {
        let error = server_error(
            reqwest::StatusCode::NOT_FOUND,
            "Code: 60. DB::Exception: Unknown table expression identifier",
        );
        assert_eq!(error.code, "CLICKHOUSE_60");
        assert!(!error.retryable);
        let wrapped = server_error(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            "{\"meta\": [], \"exception\": \"Code: 80. DB::Exception: not a View\"}",
        );
        assert_eq!(wrapped.code, "CLICKHOUSE_80");
        assert!(wrapped.message.starts_with("Code: 80."));
        assert!(!wrapped.retryable);
        let busy = server_error(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            "Code: 202. DB::Exception: Too many simultaneous queries",
        );
        assert!(busy.retryable);
    }

    #[test]
    fn catalogs_are_refused() {
        let relation = Relation {
            catalog: Some("iceberg".to_string()),
            schema: "analytics".to_string(),
            table: "orders".to_string(),
        };
        assert_eq!(
            no_catalog(&relation).unwrap_err().code,
            "CLICKHOUSE_CATALOG"
        );
    }

    #[test]
    fn csv_fields_honour_quotes() {
        assert_eq!(split_csv("a,\"b,c\",\"d\"\"e\""), vec!["a", "b,c", "d\"e"]);
        let ints = ["1".to_string(), "".to_string(), "3".to_string()];
        assert_eq!(infer_type(ints.iter()), "Int64");
    }
}
