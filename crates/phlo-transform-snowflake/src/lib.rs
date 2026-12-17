//! Snowflake adapter, over the Snowflake SQL API
//! (<https://docs.snowflake.com/en/developer-guide/sql-api/index>).
//!
//! Authentication is a programmatic access token or key-pair JWT; passwords
//! are not supported by the SQL API. A model's catalog is its Snowflake
//! database.
//!
//! Identifier case: the engine quotes every identifier it writes
//! (`"analytics"."orders"`, `"id"`), while Snowflake folds unquoted names to
//! upper case and treats quoted names as case-sensitive, so a quoted
//! lower-case name would never match a table or column created by ordinary
//! SQL. Before a statement is sent, quoted identifiers that are entirely
//! lower case are rewritten to their upper-case form, which is exactly how
//! Snowflake resolves the same name unquoted (and what
//! `QUOTED_IDENTIFIERS_IGNORE_CASE` does). Mixed- or upper-case quoted names
//! are left alone, and string literals and comments are never touched.
//! Column names read back are folded to lower case for the same reason.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use phlo_transform_core::Relation;
use phlo_transform_engine::{
    Adapter, AdapterError, CatalogRequest, CatalogStatus, ColumnInfo, QueryResult,
};

/// How the adapter authenticates.
#[derive(Clone)]
pub enum SnowflakeAuth {
    /// A programmatic access token.
    Token(String),
    /// An unencrypted PKCS#8 RSA private key (PEM) registered on the user;
    /// the adapter signs short-lived JWTs with it.
    KeyPair { private_key_pem: String },
}

impl std::fmt::Debug for SnowflakeAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            SnowflakeAuth::Token(_) => "Token(<redacted>)",
            SnowflakeAuth::KeyPair { .. } => "KeyPair(<redacted>)",
        })
    }
}

/// Configuration for a Snowflake connection.
#[derive(Clone, Debug)]
pub struct SnowflakeConfig {
    /// Account identifier, e.g. `myorg-myaccount`.
    pub account: String,
    /// API base URL. Defaults to `https://<account>.snowflakecomputing.com`.
    pub endpoint: String,
    pub user: String,
    pub auth: SnowflakeAuth,
    pub warehouse: Option<String>,
    pub database: Option<String>,
    pub schema: Option<String>,
    pub role: Option<String>,
    pub timeout: Duration,
}

impl SnowflakeConfig {
    pub fn new(account: impl Into<String>, user: impl Into<String>, auth: SnowflakeAuth) -> Self {
        let account = account.into();
        Self {
            endpoint: format!("https://{}.snowflakecomputing.com", account.to_lowercase()),
            account,
            user: user.into(),
            auth,
            warehouse: None,
            database: None,
            schema: None,
            role: None,
            timeout: Duration::from_secs(3600),
        }
    }
}

/// A Snowflake-backed adapter.
pub struct SnowflakeAdapter {
    client: reqwest::Client,
    config: SnowflakeConfig,
    signer: Option<Arc<JwtSigner>>,
    /// Statement handles executing through this adapter instance.
    in_flight: Arc<Mutex<BTreeSet<String>>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatementResponse {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    sql_state: Option<String>,
    #[serde(default)]
    statement_handle: Option<String>,
    #[serde(default)]
    result_set_meta_data: Option<ResultMetadata>,
    #[serde(default)]
    data: Option<Vec<Vec<Value>>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultMetadata {
    #[serde(default)]
    row_type: Vec<RowType>,
    #[serde(default)]
    partition_info: Vec<Value>,
}

#[derive(Debug, Deserialize)]
struct RowType {
    name: String,
    #[serde(default, rename = "type")]
    kind: String,
}

impl SnowflakeAdapter {
    pub fn new(config: SnowflakeConfig) -> Result<Self, AdapterError> {
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|error| AdapterError::new("SNOWFLAKE_CLIENT", error.to_string()))?;
        let signer = match &config.auth {
            SnowflakeAuth::KeyPair { private_key_pem } => Some(Arc::new(JwtSigner::new(
                &config.account,
                &config.user,
                private_key_pem,
            )?)),
            SnowflakeAuth::Token(_) => None,
        };
        Ok(Self {
            client,
            config,
            signer,
            in_flight: Arc::new(Mutex::new(BTreeSet::new())),
        })
    }

    fn authorize(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, AdapterError> {
        let (token, kind) = match (&self.config.auth, &self.signer) {
            (SnowflakeAuth::Token(token), _) => (token.clone(), "PROGRAMMATIC_ACCESS_TOKEN"),
            (SnowflakeAuth::KeyPair { .. }, Some(signer)) => (signer.token()?, "KEYPAIR_JWT"),
            (SnowflakeAuth::KeyPair { .. }, None) => {
                return Err(AdapterError::new(
                    "SNOWFLAKE_AUTH",
                    "key-pair signer missing",
                ))
            }
        };
        Ok(request
            .bearer_auth(token)
            .header("X-Snowflake-Authorization-Token-Type", kind)
            .header("Accept", "application/json")
            .header(
                "User-Agent",
                concat!("phlo-transform/", env!("CARGO_PKG_VERSION")),
            ))
    }

    /// Run one statement and collect every result partition.
    pub async fn run(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        let statement = fold_quoted_identifiers(sql);
        let mut body = json!({ "statement": statement, "timeout": self.config.timeout.as_secs() });
        for (key, value) in [
            ("warehouse", &self.config.warehouse),
            ("database", &self.config.database),
            ("schema", &self.config.schema),
            ("role", &self.config.role),
        ] {
            if let Some(value) = value {
                body[key] = json!(value);
            }
        }
        let request_id = uuid::Uuid::new_v4();
        let url = format!(
            "{}/api/v2/statements?requestId={request_id}",
            self.config.endpoint.trim_end_matches('/')
        );
        let request = self.authorize(self.client.post(&url).json(&body))?;
        let (mut status, mut payload) = self.send(request).await?;

        let handle = payload.statement_handle.clone();
        if let Some(handle) = &handle {
            if let Ok(mut set) = self.in_flight.lock() {
                set.insert(handle.clone());
            }
        }
        let outcome = async {
            // 202: still running. Poll the statement until it finishes.
            let mut delay = Duration::from_millis(200);
            while status == reqwest::StatusCode::ACCEPTED {
                let Some(handle) = &handle else {
                    return Err(AdapterError::new(
                        "SNOWFLAKE_RESPONSE",
                        "statement still running but no handle was returned",
                    ));
                };
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
                let request = self.authorize(self.client.get(self.statement_url(handle)))?;
                (status, payload) = self.send(request).await?;
            }
            self.collect(payload).await
        }
        .await;
        if let Some(handle) = &handle {
            if let Ok(mut set) = self.in_flight.lock() {
                set.remove(handle);
            }
        }
        outcome
    }

    fn statement_url(&self, handle: &str) -> String {
        format!(
            "{}/api/v2/statements/{handle}",
            self.config.endpoint.trim_end_matches('/')
        )
    }

    async fn collect(&self, payload: StatementResponse) -> Result<QueryResult, AdapterError> {
        let handle = payload.statement_handle.clone();
        let (columns, kinds, partitions) = match &payload.result_set_meta_data {
            Some(metadata) => (
                metadata
                    .row_type
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>(),
                metadata
                    .row_type
                    .iter()
                    .map(|column| column.kind.to_ascii_lowercase())
                    .collect::<Vec<_>>(),
                metadata.partition_info.len(),
            ),
            None => (Vec::new(), Vec::new(), 0),
        };
        let convert = |row: Vec<Value>| -> Vec<String> {
            row.into_iter()
                .enumerate()
                .map(|(index, value)| {
                    render_value(value, kinds.get(index).map(String::as_str).unwrap_or(""))
                })
                .collect()
        };
        let mut rows: Vec<Vec<String>> = payload
            .data
            .unwrap_or_default()
            .into_iter()
            .map(convert)
            .collect();
        if let Some(handle) = &handle {
            for partition in 1..partitions {
                let url = format!("{}?partition={partition}", self.statement_url(handle));
                let request = self.authorize(self.client.get(url))?;
                let (_, page) = self.send(request).await?;
                rows.extend(page.data.unwrap_or_default().into_iter().map(convert));
            }
        }
        Ok(QueryResult {
            query_id: handle,
            columns,
            row_count: rows.len() as u64,
            rows,
        })
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<(reqwest::StatusCode, StatementResponse), AdapterError> {
        let response = request.send().await.map_err(|error| {
            AdapterError::new("SNOWFLAKE_TRANSPORT", error.to_string()).retryable()
        })?;
        let status = response.status();
        let text = response.text().await.map_err(|error| {
            AdapterError::new("SNOWFLAKE_TRANSPORT", error.to_string()).retryable()
        })?;
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            return Err(AdapterError::new(
                "SNOWFLAKE_AUTH",
                format!(
                    "Snowflake rejected the credentials ({})",
                    serde_json::from_str::<StatementResponse>(&text)
                        .ok()
                        .and_then(|payload| payload.message)
                        .unwrap_or_else(|| status.to_string())
                ),
            ));
        }
        let payload: Option<StatementResponse> = serde_json::from_str(&text).ok();
        if status.is_success() {
            return payload.map(|payload| (status, payload)).ok_or_else(|| {
                AdapterError::new("SNOWFLAKE_RESPONSE", "unreadable Snowflake response")
            });
        }
        let (code, message) = match &payload {
            Some(payload) => (
                payload.code.clone(),
                [
                    payload.message.clone(),
                    payload
                        .sql_state
                        .clone()
                        .map(|state| format!("SQL state {state}")),
                ]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join("; "),
            ),
            None => (None, text.trim().to_string()),
        };
        let error = AdapterError::new(
            match code {
                Some(code) => format!("SNOWFLAKE_{code}"),
                None => format!("SNOWFLAKE_HTTP_{}", status.as_u16()),
            },
            if message.is_empty() {
                format!("Snowflake returned HTTP {status}")
            } else {
                message
            },
        );
        // Throttling, gateway errors and statement timeouts can pass on a
        // retry; SQL errors (422) cannot.
        match status.as_u16() {
            408 | 429 | 500 | 502 | 503 | 504 => Err(error.retryable()),
            _ => Err(error),
        }
    }

    /// `database.schema.table`, or `schema.table` in the session database.
    fn target(relation: &Relation) -> String {
        relation.sql()
    }

    /// The `INFORMATION_SCHEMA` a relation's metadata lives in.
    fn information_schema(&self, relation: &Relation) -> String {
        match &relation.catalog {
            Some(database) => format!("{}.INFORMATION_SCHEMA", quote(database)),
            None => "INFORMATION_SCHEMA".to_string(),
        }
    }

    async fn table_type(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        let filter = format!(
            "WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
            literal(&fold(&relation.schema)),
            literal(&fold(&relation.table))
        );
        let schema = self.information_schema(relation);
        let tables = self
            .run(&format!("SELECT TABLE_TYPE FROM {schema}.TABLES {filter}"))
            .await?;
        if let Some(kind) = tables.rows.first().and_then(|row| row.first()) {
            return Ok(Some(kind.clone()));
        }
        // Snowflake lists views in TABLES too; asking VIEWS as well keeps
        // the answer right where an implementation lists them separately.
        let views = self
            .run(&format!("SELECT 'VIEW' FROM {schema}.VIEWS {filter}"))
            .await?;
        Ok(views.rows.first().and_then(|row| row.first()).cloned())
    }

    /// `CREATE OR REPLACE` refuses an object of the other kind: drop a view
    /// before building a table there (`table` true), or a table before a
    /// view.
    async fn drop_other_kind(&self, relation: &Relation, table: bool) -> Result<(), AdapterError> {
        let Some(kind) = self.table_type(relation).await? else {
            return Ok(());
        };
        let is_view = kind.eq_ignore_ascii_case("VIEW");
        let target = Self::target(relation);
        if table && is_view {
            self.run(&format!("DROP VIEW {target}")).await?;
        } else if !table && !is_view {
            self.run(&format!("DROP TABLE {target}")).await?;
        }
        Ok(())
    }

    async fn column_list(&self, relation: &Relation) -> Result<Vec<String>, AdapterError> {
        let columns = self.relation_columns(relation).await?;
        if columns.is_empty() {
            return Err(AdapterError::new(
                "SNOWFLAKE_COLUMNS",
                format!(
                    "cannot write into {}: relation columns are unknown",
                    relation.display()
                ),
            ));
        }
        Ok(columns
            .into_iter()
            .map(|column| quote(&column.name))
            .collect())
    }
}

#[async_trait]
impl Adapter for SnowflakeAdapter {
    fn name(&self) -> &str {
        "snowflake"
    }

    async fn relation_exists(&self, relation: &Relation) -> Result<bool, AdapterError> {
        Ok(self.table_type(relation).await?.is_some())
    }

    async fn execute(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        self.run(sql).await
    }

    async fn create_or_replace_view(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.drop_other_kind(relation, false).await?;
        self.run(&format!(
            "CREATE OR REPLACE VIEW {} AS {sql}",
            Self::target(relation)
        ))
        .await
    }

    async fn create_or_replace_table(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.drop_other_kind(relation, true).await?;
        self.run(&format!(
            "CREATE OR REPLACE TABLE {} AS {sql}",
            Self::target(relation)
        ))
        .await
    }

    async fn append(&self, relation: &Relation, sql: &str) -> Result<QueryResult, AdapterError> {
        let columns = self.column_list(relation).await?.join(", ");
        self.run(&format!(
            "INSERT INTO {} ({columns}) SELECT {columns} FROM ({sql}) AS __phlo_src",
            Self::target(relation)
        ))
        .await
    }

    async fn merge(
        &self,
        relation: &Relation,
        key_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let columns = self.column_list(relation).await?;
        let keys: Vec<String> = key_columns.iter().map(|key| quote(key)).collect();
        let is_key = |column: &String| {
            keys.iter()
                .any(|key| fold_quoted_identifiers(key) == fold_quoted_identifiers(column))
        };
        let update: Vec<String> = columns
            .iter()
            .filter(|column| !is_key(column))
            .map(|column| format!("t.{column} = s.{column}"))
            .collect();
        let on: Vec<String> = keys
            .iter()
            .map(|key| format!("t.{key} = s.{key}"))
            .collect();
        let mut merge = format!(
            "MERGE INTO {} t USING ({sql}) s ON ({})",
            Self::target(relation),
            on.join(" AND ")
        );
        if !update.is_empty() {
            merge.push_str(&format!(
                " WHEN MATCHED THEN UPDATE SET {}",
                update.join(", ")
            ));
        }
        merge.push_str(&format!(
            " WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
            columns.join(", "),
            columns
                .iter()
                .map(|column| format!("s.{column}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        self.run(&merge).await
    }

    async fn replace_partitions(
        &self,
        relation: &Relation,
        partition_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let target = Self::target(relation);
        let insert = self.column_list(relation).await?.join(", ");
        let matched = partition_columns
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

    async fn cancel(&self, query_id: &str) -> Result<(), AdapterError> {
        let url = format!("{}/cancel", self.statement_url(query_id));
        let request = self.authorize(self.client.post(url))?;
        self.send(request).await?;
        Ok(())
    }

    fn track_attempt(&self) -> Option<Arc<dyn Adapter>> {
        Some(Arc::new(Self {
            client: self.client.clone(),
            config: self.config.clone(),
            signer: self.signer.clone(),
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
        let result = self
            .run(&format!(
                "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE \
                 FROM {}.COLUMNS WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} \
                 ORDER BY ORDINAL_POSITION",
                self.information_schema(relation),
                literal(&fold(&relation.schema)),
                literal(&fold(&relation.table))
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
                let name = unfold(row.first()?);
                let data_type = portable_type(
                    row.get(1).map(String::as_str).unwrap_or_default(),
                    row.get(2).and_then(|value| value.parse().ok()),
                    row.get(3).and_then(|value| value.parse().ok()),
                );
                let nullable = row
                    .get(4)
                    .is_none_or(|value| value.eq_ignore_ascii_case("YES"));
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
        // Databases are the account's to create; the adapter only creates
        // schemas inside them.
        Ok(CatalogStatus::Unmanaged)
    }

    async fn ensure_schema(&self, relation: &Relation) -> Result<(), AdapterError> {
        let schema = match &relation.catalog {
            Some(database) => format!("{}.{}", quote(database), quote(&relation.schema)),
            None => quote(&relation.schema),
        };
        self.run(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"))
            .await?;
        Ok(())
    }

    /// `LAST_ALTERED`, `ROW_COUNT` and `BYTES` from `INFORMATION_SCHEMA`
    /// plus a schema fingerprint: any write changes `LAST_ALTERED`.
    async fn source_state(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        let Ok(columns) = self.relation_columns(relation).await else {
            return Ok(None);
        };
        let mut parts: Vec<String> = columns
            .iter()
            .map(|column| format!("{}:{}", column.name, column.data_type))
            .collect();
        if let Ok(result) = self
            .run(&format!(
                "SELECT LAST_ALTERED, ROW_COUNT, BYTES FROM {}.TABLES \
                 WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
                self.information_schema(relation),
                literal(&fold(&relation.schema)),
                literal(&fold(&relation.table))
            ))
            .await
        {
            if let Some(row) = result.rows.first() {
                parts.push(format!("table:{}", row.join("/")));
            }
        }
        Ok(Some(format!("snowflake:{}", fingerprint(parts))))
    }

    async fn partition_counts(
        &self,
        _relation: &Relation,
        _partition_columns: &[String],
    ) -> Result<Option<Vec<(String, i64)>>, AdapterError> {
        Ok(None)
    }

    /// Seeds are small reference inputs: infer a type per column, create
    /// the table, then insert in batches.
    async fn load_csv(
        &self,
        relation: &Relation,
        path: &Path,
    ) -> Result<QueryResult, AdapterError> {
        let mut reader = csv::Reader::from_path(path)
            .map_err(|error| AdapterError::new("SEED_IO", error.to_string()))?;
        let headers: Vec<String> = reader
            .headers()
            .map_err(|error| AdapterError::new("SEED_IO", error.to_string()))?
            .iter()
            .map(str::to_string)
            .collect();
        let mut rows: Vec<Vec<String>> = Vec::new();
        for record in reader.records() {
            let record = record.map_err(|error| AdapterError::new("SEED_IO", error.to_string()))?;
            rows.push(record.iter().map(str::to_string).collect());
        }
        let types: Vec<&str> = (0..headers.len())
            .map(|index| infer_type(rows.iter().filter_map(|row| row.get(index))))
            .collect();
        let target = Self::target(relation);
        self.drop_other_kind(relation, true).await?;
        self.run(&format!(
            "CREATE OR REPLACE TABLE {target} ({})",
            headers
                .iter()
                .zip(&types)
                .map(|(name, data_type)| format!("{} {data_type}", quote(name)))
                .collect::<Vec<_>>()
                .join(", ")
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

/// Signs key-pair JWTs: `iss` is `ACCOUNT.USER.SHA256:<public key
/// fingerprint>`, `sub` is `ACCOUNT.USER`, valid for one hour. Tokens are
/// cached and re-signed five minutes before they expire.
struct JwtSigner {
    key: aws_lc_rs::signature::RsaKeyPair,
    issuer: String,
    subject: String,
    cached: Mutex<Option<(String, u64)>>,
}

impl JwtSigner {
    fn new(account: &str, user: &str, private_key_pem: &str) -> Result<Self, AdapterError> {
        use rustls_pki_types::pem::PemObject;
        let invalid = |detail: String| {
            AdapterError::new(
                "SNOWFLAKE_KEY",
                format!("the Snowflake private key is not an unencrypted PKCS#8 RSA key: {detail}"),
            )
        };
        let der = rustls_pki_types::PrivatePkcs8KeyDer::from_pem_slice(private_key_pem.as_bytes())
            .map_err(|error| invalid(error.to_string()))?;
        let key = aws_lc_rs::signature::RsaKeyPair::from_pkcs8(der.secret_pkcs8_der())
            .map_err(|error| invalid(error.to_string()))?;
        use aws_lc_rs::signature::KeyPair;
        let spki = rsa_spki(key.public_key().as_ref());
        let fingerprint = STANDARD.encode(Sha256::digest(&spki));
        let account = jwt_account(account);
        let user = user.to_uppercase();
        Ok(Self {
            key,
            issuer: format!("{account}.{user}.SHA256:{fingerprint}"),
            subject: format!("{account}.{user}"),
            cached: Mutex::new(None),
        })
    }

    fn token(&self) -> Result<String, AdapterError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default();
        if let Ok(cached) = self.cached.lock() {
            if let Some((token, expires)) = cached.as_ref() {
                if now + 300 < *expires {
                    return Ok(token.clone());
                }
            }
        }
        let expires = now + 3600;
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            json!({ "iss": self.issuer, "sub": self.subject, "iat": now, "exp": expires })
                .to_string(),
        );
        let signing_input = format!("{header}.{claims}");
        let mut signature = vec![0; self.key.public_modulus_len()];
        self.key
            .sign(
                &aws_lc_rs::signature::RSA_PKCS1_SHA256,
                &aws_lc_rs::rand::SystemRandom::new(),
                signing_input.as_bytes(),
                &mut signature,
            )
            .map_err(|_| AdapterError::new("SNOWFLAKE_KEY", "could not sign the Snowflake JWT"))?;
        let token = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(signature));
        if let Ok(mut cached) = self.cached.lock() {
            *cached = Some((token.clone(), expires));
        }
        Ok(token)
    }
}

/// The account part of a JWT: upper case, and for a legacy locator with a
/// region (`xy12345.eu-west-1`) only the locator.
fn jwt_account(account: &str) -> String {
    let account = if account.contains('.') {
        account.split('.').next().unwrap_or(account)
    } else {
        account
    };
    account.to_uppercase()
}

/// Wrap a PKCS#1 `RSAPublicKey` in a `SubjectPublicKeyInfo`, the DER
/// Snowflake fingerprints.
fn rsa_spki(pkcs1: &[u8]) -> Vec<u8> {
    fn length(len: usize) -> Vec<u8> {
        if len < 0x80 {
            vec![len as u8]
        } else {
            let bytes: Vec<u8> = len
                .to_be_bytes()
                .into_iter()
                .skip_while(|byte| *byte == 0)
                .collect();
            let mut out = vec![0x80 | bytes.len() as u8];
            out.extend(bytes);
            out
        }
    }
    // AlgorithmIdentifier { rsaEncryption, NULL }.
    let algorithm: &[u8] = &[
        0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00,
    ];
    let mut bit_string = vec![0x03];
    bit_string.extend(length(pkcs1.len() + 1));
    bit_string.push(0x00);
    bit_string.extend_from_slice(pkcs1);
    let mut spki = vec![0x30];
    spki.extend(length(algorithm.len() + bit_string.len()));
    spki.extend_from_slice(algorithm);
    spki.extend(bit_string);
    spki
}

/// True for a name Snowflake would store in upper case when written
/// unquoted, written here in lower case.
fn is_lower_simple(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase() || first == '_')
        && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '$')
}

/// The stored form of a name the engine writes: lower-case simple names
/// fold to upper case, anything else is kept exactly.
fn fold(name: &str) -> String {
    if is_lower_simple(name) {
        name.to_uppercase()
    } else {
        name.to_string()
    }
}

/// The inverse of [`fold`] for names read back: an upper-case simple name
/// is reported in lower case, matching how models name their columns.
fn unfold(name: &str) -> String {
    let lower = name.to_lowercase();
    if is_lower_simple(&lower) && lower.to_uppercase() == name {
        lower
    } else {
        name.to_string()
    }
}

/// Rewrite `"lower_case"` identifiers to `"LOWER_CASE"`, leaving string
/// literals (`'...'` with `''` and backslash escapes, `$$...$$`), comments
/// and other quoted identifiers untouched.
pub fn fold_quoted_identifiers(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        let next = chars.get(index + 1).copied();
        match ch {
            '\'' => {
                out.push(ch);
                index += 1;
                while index < chars.len() {
                    let current = chars[index];
                    out.push(current);
                    index += 1;
                    if current == '\\' && index < chars.len() {
                        out.push(chars[index]);
                        index += 1;
                    } else if current == '\'' {
                        if chars.get(index) == Some(&'\'') {
                            out.push('\'');
                            index += 1;
                        } else {
                            break;
                        }
                    }
                }
            }
            '$' if next == Some('$') => {
                out.push_str("$$");
                index += 2;
                while index < chars.len() {
                    if chars[index] == '$' && chars.get(index + 1) == Some(&'$') {
                        out.push_str("$$");
                        index += 2;
                        break;
                    }
                    out.push(chars[index]);
                    index += 1;
                }
            }
            '-' if next == Some('-') => {
                while index < chars.len() && chars[index] != '\n' {
                    out.push(chars[index]);
                    index += 1;
                }
            }
            '/' if next == Some('*') => {
                out.push_str("/*");
                index += 2;
                while index < chars.len() {
                    if chars[index] == '*' && chars.get(index + 1) == Some(&'/') {
                        out.push_str("*/");
                        index += 2;
                        break;
                    }
                    out.push(chars[index]);
                    index += 1;
                }
            }
            '"' => {
                let mut name = String::new();
                index += 1;
                let mut closed = false;
                while index < chars.len() {
                    if chars[index] == '"' {
                        if chars.get(index + 1) == Some(&'"') {
                            name.push('"');
                            index += 2;
                            continue;
                        }
                        index += 1;
                        closed = true;
                        break;
                    }
                    name.push(chars[index]);
                    index += 1;
                }
                let folded = if closed { fold(&name) } else { name };
                out.push('"');
                out.push_str(&folded.replace('"', "\"\""));
                if closed {
                    out.push('"');
                }
            }
            _ => {
                out.push(ch);
                index += 1;
            }
        }
    }
    out
}

/// Snowflake's type as the portable (Trino-style) name the planner's schema
/// comparison understands.
pub fn portable_type(native: &str, precision: Option<u32>, scale: Option<u32>) -> String {
    match native.to_ascii_uppercase().as_str() {
        "NUMBER" | "DECIMAL" | "NUMERIC" => match (precision, scale) {
            (_, Some(0)) | (_, None) => "bigint".to_string(),
            (Some(precision), Some(scale)) => format!("decimal({precision}, {scale})"),
            (None, Some(scale)) => format!("decimal(38, {scale})"),
        },
        "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => "bigint".to_string(),
        "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
            "double".to_string()
        }
        "TEXT" | "VARCHAR" | "STRING" | "CHAR" | "CHARACTER" => "varchar".to_string(),
        "BOOLEAN" => "boolean".to_string(),
        "DATE" => "date".to_string(),
        "TIME" => "time".to_string(),
        "TIMESTAMP_NTZ" | "TIMESTAMP" | "DATETIME" => "timestamp".to_string(),
        "TIMESTAMP_TZ" | "TIMESTAMP_LTZ" => "timestamp with time zone".to_string(),
        other => other.to_lowercase(),
    }
}

fn quote(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Render a `jsonv2` value. Dates and timestamps arrive as epoch numbers
/// (`date`: days; `timestamp_ntz`/`timestamp_ltz`: `seconds.fraction`;
/// `timestamp_tz`: the same plus an offset); they become ISO text like the
/// other adapters return.
fn render_value(value: Value, kind: &str) -> String {
    let Value::String(text) = &value else {
        return value_to_string(value);
    };
    let iso = match kind {
        "date" => text.parse::<i64>().ok().and_then(|days| {
            time::Date::from_julian_day(2_440_588 + i32::try_from(days).ok()?)
                .ok()
                .map(|date| date.to_string())
        }),
        "timestamp_ntz" | "timestamp_ltz" | "timestamp_tz" => {
            let epoch = text.split_whitespace().next().unwrap_or(text);
            epoch_to_iso(epoch)
        }
        _ => None,
    };
    iso.unwrap_or_else(|| value_to_string(value))
}

fn epoch_to_iso(epoch: &str) -> Option<String> {
    let (seconds, fraction) = epoch.split_once('.').unwrap_or((epoch, ""));
    let seconds: i64 = seconds.parse().ok()?;
    let nanos: i64 = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<9}").get(..9)?.parse().ok()?
    };
    let moment = time::OffsetDateTime::from_unix_timestamp(seconds).ok()?
        + time::Duration::nanoseconds(if seconds < 0 && nanos > 0 {
            -nanos
        } else {
            nanos
        });
    let date = moment.date();
    let clock = moment.time();
    let mut text = format!(
        "{date} {:02}:{:02}:{:02}",
        clock.hour(),
        clock.minute(),
        clock.second()
    );
    if clock.nanosecond() > 0 {
        let fraction = format!("{:09}", clock.nanosecond());
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    Some(text)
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
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    hasher
        .finalize()
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn infer_type<'a>(values: impl Iterator<Item = &'a String>) -> &'static str {
    let values: Vec<&String> = values.filter(|value| !value.is_empty()).collect();
    if values.is_empty() {
        "VARCHAR"
    } else if values.iter().all(|value| value.parse::<i64>().is_ok()) {
        "NUMBER(38, 0)"
    } else if values.iter().all(|value| value.parse::<f64>().is_ok()) {
        "FLOAT"
    } else if values
        .iter()
        .all(|value| matches!(value.to_ascii_lowercase().as_str(), "true" | "false"))
    {
        "BOOLEAN"
    } else {
        "VARCHAR"
    }
}

fn csv_literal(value: Option<&String>, data_type: &str) -> String {
    match value {
        None => "NULL".to_string(),
        Some(value) if value.is_empty() => "NULL".to_string(),
        Some(value) if data_type == "VARCHAR" => literal(value),
        Some(value) if data_type == "BOOLEAN" => value.to_ascii_uppercase(),
        Some(value) => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lower_case_quoted_identifiers_fold_to_upper_case() {
        assert_eq!(
            fold_quoted_identifiers(
                r#"MERGE INTO "analytics"."orders" t USING (select 'a "b"' AS "id", "MixedCase", "x y") s"#
            ),
            r#"MERGE INTO "ANALYTICS"."ORDERS" t USING (select 'a "b"' AS "ID", "MixedCase", "x y") s"#
        );
        // Strings, escaped quotes, dollar strings and comments are untouched.
        assert_eq!(
            fold_quoted_identifiers(
                "select 'it''s \"x\"', 'a\\'\"y\"', $$\"z\"$$ -- \"c\"\n/* \"d\" */ \"e\""
            ),
            "select 'it''s \"x\"', 'a\\'\"y\"', $$\"z\"$$ -- \"c\"\n/* \"d\" */ \"E\""
        );
        assert_eq!(fold_quoted_identifiers(r#""a""b""#), r#""a""b""#);
    }

    #[test]
    fn names_read_back_unfold_only_when_simple() {
        assert_eq!(unfold("ORDER_ID"), "order_id");
        assert_eq!(unfold("MixedCase"), "MixedCase");
        assert_eq!(unfold("x y"), "x y");
        assert_eq!(fold("order_id"), "ORDER_ID");
        assert_eq!(fold("Order_Id"), "Order_Id");
    }

    #[test]
    fn portable_types() {
        assert_eq!(portable_type("NUMBER", Some(38), Some(0)), "bigint");
        assert_eq!(portable_type("NUMBER", Some(10), Some(2)), "decimal(10, 2)");
        assert_eq!(portable_type("TEXT", None, None), "varchar");
        assert_eq!(
            portable_type("TIMESTAMP_LTZ", None, None),
            "timestamp with time zone"
        );
    }

    #[test]
    fn dates_and_timestamps_render_as_iso() {
        assert_eq!(render_value(json!("20705"), "date"), "2026-09-09");
        assert_eq!(
            render_value(json!("1757376000.123000000"), "timestamp_ntz"),
            "2025-09-09 00:00:00.123"
        );
        assert_eq!(
            render_value(json!("1757376000.000000000 1440"), "timestamp_tz"),
            "2025-09-09 00:00:00"
        );
        assert_eq!(render_value(json!("42"), "fixed"), "42");
        assert_eq!(render_value(Value::Null, "date"), "NULL");
    }

    #[test]
    fn jwt_accounts() {
        assert_eq!(jwt_account("myorg-myaccount"), "MYORG-MYACCOUNT");
        assert_eq!(jwt_account("xy12345.eu-west-1"), "XY12345");
    }

    #[test]
    fn spki_wraps_pkcs1() {
        let spki = rsa_spki(&[0x30, 0x03, 0x02, 0x01, 0x05]);
        assert_eq!(spki[0], 0x30);
        assert_eq!(spki[1] as usize, spki.len() - 2);
        assert_eq!(&spki[spki.len() - 5..], &[0x30, 0x03, 0x02, 0x01, 0x05]);
    }
}

#[cfg(test)]
mod jwt_tests {
    use super::*;
    use aws_lc_rs::encoding::AsDer;
    use aws_lc_rs::signature::{KeyPair, UnparsedPublicKey, RSA_PKCS1_2048_8192_SHA256};

    fn pem(der: &[u8]) -> String {
        let body = STANDARD.encode(der);
        let lines: Vec<&str> = body
            .as_bytes()
            .chunks(64)
            .map(|chunk| std::str::from_utf8(chunk).unwrap())
            .collect();
        format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            lines.join("\n")
        )
    }

    #[test]
    fn key_pair_jwts_are_signed_and_name_the_key() {
        let key =
            aws_lc_rs::signature::RsaKeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();
        let der = key.as_der().unwrap();
        let signer = JwtSigner::new("myorg-acct", "phlo_user", &pem(der.as_ref())).unwrap();
        assert!(signer.issuer.starts_with("MYORG-ACCT.PHLO_USER.SHA256:"));
        assert_eq!(signer.subject, "MYORG-ACCT.PHLO_USER");

        let token = signer.token().unwrap();
        assert_eq!(token, signer.token().unwrap(), "tokens are cached");
        let (signing_input, signature) = token.rsplit_once('.').unwrap();
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.public_key().as_ref())
            .verify(
                signing_input.as_bytes(),
                &URL_SAFE_NO_PAD.decode(signature).unwrap(),
            )
            .expect("signature verifies");
        let claims: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(signing_input.split('.').nth(1).unwrap())
                .unwrap(),
        )
        .unwrap();
        assert_eq!(claims["sub"], "MYORG-ACCT.PHLO_USER");
        assert_eq!(
            claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(),
            3600
        );
    }

    #[test]
    fn encrypted_or_non_rsa_keys_are_refused() {
        let error = JwtSigner::new("a", "u", "not a key").err().unwrap();
        assert_eq!(error.code, "SNOWFLAKE_KEY");
    }
}
