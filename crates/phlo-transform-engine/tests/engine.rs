//! Engine tests using a fake adapter.
//!
//! These verify planning, dependency-ordered execution, bounded concurrency,
//! partial-failure blocking, tests and state persistence without a live
//! warehouse.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use phlo_transform_core::{
    compile, compile_with_options, resolve_selection, ColumnContract, Compilation, DataType,
    DiffPolicySpec, EmptySchemaProvider, EmptySourceStateProvider, IncrementalStrategy,
    Materialization, ModelContract, ModelId, ModelOrigin, Nullability, Relation, RelationSchema,
    SchemaColumn, Selection, SelectorSet, SemanticModel, SemanticProject, SemanticSeed,
    SemanticTest, SourceId, SourceStateProvider, StaticSchemaProvider, StaticSourceStateProvider,
    TestId,
};
use phlo_transform_engine::{
    branch_diff, catalog_name, changed_models, cleanup_candidate, collect_source_states,
    ensure_candidate, ensure_environment, environment_artifact_name, environment_artifacts,
    evaluate_promotion, materialized_for_environment, persist_branch_diff, read_environment_for,
    seeds_for_environment, write_environment_artifacts, Adapter, AdapterError, ArtifactWriter,
    BranchDiffReport, BranchDiffRequest, CancelHandle, CandidateProvenance, CatalogRequest,
    CatalogStatus, ColumnInfo, ContractSafety, DatasetStatus, EngineError, EngineEvent,
    EnvironmentContext, EnvironmentMode, EnvironmentSetup, EnvironmentSpec, EvidenceKind,
    EvidenceRecord, ExecutionStatus, FailureCategory, LineageDiffArtifact, LineageEnvironment,
    MaterializedRecord, Membership, ModelResult, ModelRunRecord, Plan, PlanAction, PlanOptions,
    Planner, PromotionOptions, PromotionRecord, QueryResult, ReasonKind, RetryPolicy, RunOptions,
    RunRecord, RunResult, RunSummary, Runner, SeedRecord, SeedRunRecord, SqliteStateStore,
    StateStore, StoredPlan, StoredRun, TestRunRecord, SCHEMA_VERSION,
};

/// How a target should fail: the error to return, and how many attempts it
/// applies to (`None` = every attempt).
#[derive(Clone)]
struct FailSpec {
    error: AdapterError,
    times: Option<usize>,
}

#[derive(Default)]
struct FakeAdapter {
    existing: Arc<Mutex<BTreeSet<String>>>,
    fail_targets: Arc<Mutex<BTreeSet<String>>>,
    /// Per-target injected failures: `(error, times)` — `times` bounds the
    /// failure to the first N attempts so `flaky` targets recover.
    fail_modes: Arc<Mutex<BTreeMap<String, FailSpec>>>,
    /// Attempt counts per target, for asserting retry behaviour.
    attempt_counts: Arc<Mutex<BTreeMap<String, usize>>>,
    /// Per-target delay override, for fail-fast/timeout tests.
    delay_for: Arc<Mutex<BTreeMap<String, u64>>>,
    created: Arc<Mutex<Vec<String>>>,
    appends: Arc<Mutex<Vec<String>>>,
    append_sqls: Arc<Mutex<Vec<String>>>,
    merges: Arc<Mutex<Vec<String>>>,
    replaced_partitions: Arc<Mutex<Vec<String>>>,
    /// SQL handed to `create_or_replace_table` and `replace_partitions`.
    write_sqls: Arc<Mutex<Vec<String>>>,
    columns: Arc<Mutex<Vec<ColumnInfo>>>,
    /// Per-relation column metadata (keyed by `relation.display()`); the
    /// shared `columns` list remains the fallback.
    relation_columns: Arc<Mutex<BTreeMap<String, Vec<ColumnInfo>>>>,
    /// Row counts keyed by `relation.sql()`, answering `SELECT count(*)`.
    relation_counts: Arc<Mutex<BTreeMap<String, i64>>>,
    loaded_csvs: Arc<Mutex<Vec<String>>>,
    fail_loads: Arc<Mutex<BTreeSet<String>>>,
    source_states: Arc<Mutex<BTreeMap<String, String>>>,
    /// Strong output identities per relation — simulates an adapter that can
    /// prove physical contents (Iceberg-style snapshot ids). Relations
    /// absent from this map report `None`, like a non-Iceberg Trino table.
    output_identities: Arc<Mutex<BTreeMap<String, String>>>,
    max_value: Arc<Mutex<Option<String>>>,
    test_rows: Arc<Mutex<u64>>,
    delay_ms: u64,
    current: Arc<AtomicUsize>,
    max_concurrent: Arc<AtomicUsize>,
    /// Query ids in flight through *this* adapter handle — a tracked
    /// attempt view gets its own registry.
    in_flight: Arc<Mutex<BTreeSet<String>>>,
    /// Query ids passed to `cancel` — shared across tracked views so tests
    /// can observe what the runner killed.
    cancelled: Arc<Mutex<BTreeSet<String>>>,
    /// Catalogs this adapter claims to have provisioned — a first call for
    /// a name reports `Created`, later calls report `Unverified` (the fake
    /// cannot read back the bound ref, like Trino).
    catalogs: Arc<Mutex<BTreeSet<String>>>,
    /// When set, `ensure_catalog` reports `Unmanaged` regardless — the fake
    /// plays a non-provisioning adapter like DuckDB.
    catalogs_unmanaged: Arc<AtomicBool>,
    /// Raw SQL passed to `execute` — lets tests observe the DDL
    /// `drop_catalog` sends through it.
    executed: Arc<Mutex<Vec<String>>>,
    /// Metadata round trips by method name — `relation_exists`,
    /// `relation_columns`, `output_identity`, `source_state` — so scaling
    /// tests can count how many warehouse calls a plan makes.
    metadata_calls: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl FakeAdapter {
    fn with_delay(delay_ms: u64) -> Self {
        Self {
            delay_ms,
            ..Default::default()
        }
    }

    fn failing(target: &str) -> Self {
        let adapter = Self::default();
        adapter
            .fail_targets
            .lock()
            .unwrap()
            .insert(target.to_string());
        adapter
    }

    /// `target` fails with `error` on every attempt.
    fn fail_with(&self, target: &str, error: AdapterError) {
        self.fail_modes
            .lock()
            .unwrap()
            .insert(target.to_string(), FailSpec { error, times: None });
    }

    /// `target` fails with `error` on its first `times` attempts, then
    /// succeeds — a transiently failing target.
    fn fail_first(&self, target: &str, times: usize, error: AdapterError) {
        self.fail_modes.lock().unwrap().insert(
            target.to_string(),
            FailSpec {
                error,
                times: Some(times),
            },
        );
    }

    /// `target` takes `delay_ms` to build regardless of the global delay.
    fn slow_target(&self, target: &str, delay_ms: u64) {
        self.delay_for
            .lock()
            .unwrap()
            .insert(target.to_string(), delay_ms);
    }

    /// How many attempts a target saw.
    fn attempts(&self, target: &str) -> usize {
        self.attempt_counts
            .lock()
            .unwrap()
            .get(target)
            .copied()
            .unwrap_or(0)
    }

    /// Stop failing a target — the simulated "fix" between runs.
    fn heal(&self, target: &str) {
        self.fail_targets.lock().unwrap().remove(target);
        self.fail_modes.lock().unwrap().remove(target);
    }

    fn set_test_rows(&self, rows: u64) {
        *self.test_rows.lock().unwrap() = rows;
    }

    /// Record a metadata round trip and simulate its latency — these are
    /// the per-relation warehouse calls (`relation_exists` et al.) whose
    /// serialization the scaling measurements quantify.
    async fn metadata_probe(&self, method: &str) {
        *self
            .metadata_calls
            .lock()
            .unwrap()
            .entry(method.to_string())
            .or_insert(0) += 1;
        if self.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
        }
    }

    /// Metadata round-trip counts by method name.
    fn metadata_calls(&self) -> BTreeMap<String, usize> {
        self.metadata_calls.lock().unwrap().clone()
    }

    fn set_source_state(&self, relation: &str, state: &str) {
        self.source_states
            .lock()
            .unwrap()
            .insert(relation.to_string(), state.to_string());
    }

    fn set_output_identity(&self, relation: &str, identity: &str) {
        self.output_identities
            .lock()
            .unwrap()
            .insert(relation.to_string(), identity.to_string());
    }

    fn set_columns(&self, columns: Vec<ColumnInfo>) {
        *self.columns.lock().unwrap() = columns;
    }

    /// Per-relation columns, keyed by `relation.display()`.
    fn set_relation_columns(&self, relation: &str, columns: Vec<ColumnInfo>) {
        self.relation_columns
            .lock()
            .unwrap()
            .insert(relation.to_string(), columns);
    }

    /// A row count answered for `SELECT count(*) FROM <relation>`.
    fn set_row_count(&self, relation: &Relation, rows: i64) {
        self.relation_counts
            .lock()
            .unwrap()
            .insert(relation.sql(), rows);
    }

    fn set_max_value(&self, value: &str) {
        *self.max_value.lock().unwrap() = Some(value.to_string());
    }

    /// Query ids `cancel` was asked to kill (across all tracked views).
    fn cancelled_queries(&self) -> Vec<String> {
        self.cancelled.lock().unwrap().iter().cloned().collect()
    }

    /// A per-attempt view sharing all fake state except the in-flight
    /// registry — mirrors how a real adapter reports only its own queries.
    fn attempt_view(&self) -> Self {
        Self {
            existing: self.existing.clone(),
            fail_targets: self.fail_targets.clone(),
            fail_modes: self.fail_modes.clone(),
            attempt_counts: self.attempt_counts.clone(),
            delay_for: self.delay_for.clone(),
            created: self.created.clone(),
            appends: self.appends.clone(),
            append_sqls: self.append_sqls.clone(),
            merges: self.merges.clone(),
            replaced_partitions: self.replaced_partitions.clone(),
            write_sqls: self.write_sqls.clone(),
            columns: self.columns.clone(),
            relation_columns: self.relation_columns.clone(),
            relation_counts: self.relation_counts.clone(),
            loaded_csvs: self.loaded_csvs.clone(),
            fail_loads: self.fail_loads.clone(),
            source_states: self.source_states.clone(),
            output_identities: self.output_identities.clone(),
            max_value: self.max_value.clone(),
            test_rows: self.test_rows.clone(),
            delay_ms: self.delay_ms,
            current: self.current.clone(),
            max_concurrent: self.max_concurrent.clone(),
            in_flight: Arc::new(Mutex::new(BTreeSet::new())),
            cancelled: self.cancelled.clone(),
            catalogs: self.catalogs.clone(),
            catalogs_unmanaged: self.catalogs_unmanaged.clone(),
            executed: self.executed.clone(),
            metadata_calls: self.metadata_calls.clone(),
        }
    }

    async fn create(
        &self,
        relation: &Relation,
        query_id: &str,
    ) -> Result<QueryResult, AdapterError> {
        // A unique id per (operation, target): registering it before the
        // delay means a dropped future leaves the id in-flight, matching
        // how a warehouse keeps running the statement.
        let qid = format!("{query_id}:{}", relation.display());
        self.in_flight.lock().unwrap().insert(qid.clone());
        let result = self.create_inner(relation, &qid).await;
        self.in_flight.lock().unwrap().remove(&qid);
        result
    }

    async fn create_inner(
        &self,
        relation: &Relation,
        query_id: &str,
    ) -> Result<QueryResult, AdapterError> {
        let display = relation.display();
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent.fetch_max(now, Ordering::SeqCst);
        let delay = self
            .delay_for
            .lock()
            .unwrap()
            .get(&display)
            .copied()
            .unwrap_or(self.delay_ms);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        self.current.fetch_sub(1, Ordering::SeqCst);

        let attempt = {
            let mut counts = self.attempt_counts.lock().unwrap();
            let count = counts.entry(display.clone()).or_default();
            *count += 1;
            *count
        };
        if let Some(spec) = self.fail_modes.lock().unwrap().get(&display).cloned() {
            if spec.times.is_none_or(|times| attempt <= times) {
                return Err(spec.error);
            }
        }
        if self.fail_targets.lock().unwrap().contains(&display) {
            return Err(AdapterError::new(
                "FAKE001",
                format!("simulated failure for {display}"),
            ));
        }
        self.created.lock().unwrap().push(display.clone());
        self.existing.lock().unwrap().insert(display);
        Ok(QueryResult {
            query_id: Some(query_id.to_string()),
            ..Default::default()
        })
    }
}

#[async_trait]
impl Adapter for FakeAdapter {
    fn name(&self) -> &str {
        "fake"
    }

    async fn relation_exists(&self, relation: &Relation) -> Result<bool, AdapterError> {
        self.metadata_probe("relation_exists").await;
        Ok(self.existing.lock().unwrap().contains(&relation.display()))
    }

    /// Batch-capable like Trino: one catalog query answers the whole slice,
    /// so the probe count is one regardless of how many relations arrive.
    async fn relations_exist(&self, relations: &[Relation]) -> Result<Vec<bool>, AdapterError> {
        if relations.is_empty() {
            return Ok(Vec::new());
        }
        self.metadata_probe("relations_exist").await;
        let existing = self.existing.lock().unwrap();
        Ok(relations
            .iter()
            .map(|relation| existing.contains(&relation.display()))
            .collect())
    }

    async fn execute(&self, sql: &str) -> Result<QueryResult, AdapterError> {
        self.executed.lock().unwrap().push(sql.to_string());
        if let Some(relation) = sql.strip_prefix("SELECT count(*) FROM ") {
            let rows = self
                .relation_counts
                .lock()
                .unwrap()
                .get(relation)
                .copied()
                .unwrap_or(0);
            return Ok(QueryResult {
                query_id: Some("count-query".to_string()),
                columns: vec!["count".to_string()],
                rows: vec![vec![rows.to_string()]],
                row_count: 1,
            });
        }
        // Other count queries (keyed diffs' added/removed/modified/unchanged)
        // answer one zero per `count(*)` — the fake models empty tables.
        if sql.contains("count(*)") {
            let columns = sql.matches("count(*)").count().max(1);
            return Ok(QueryResult {
                query_id: Some("count-query".to_string()),
                columns: vec!["count".to_string(); columns],
                rows: vec![vec!["0".to_string(); columns]],
                row_count: 1,
            });
        }
        if sql.to_ascii_lowercase().contains("max(") {
            if let Some(value) = self.max_value.lock().unwrap().clone() {
                return Ok(QueryResult {
                    query_id: Some("max-query".to_string()),
                    columns: vec!["max".to_string()],
                    rows: vec![vec![value]],
                    row_count: 1,
                });
            }
        }
        let rows = *self.test_rows.lock().unwrap();
        Ok(QueryResult {
            query_id: Some("test-query".to_string()),
            row_count: rows,
            ..Default::default()
        })
    }

    async fn create_or_replace_view(
        &self,
        relation: &Relation,
        _sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.create(relation, "view-query").await
    }

    async fn create_or_replace_table(
        &self,
        relation: &Relation,
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.write_sqls.lock().unwrap().push(sql.to_string());
        self.create(relation, "table-query").await
    }

    async fn append(&self, relation: &Relation, sql: &str) -> Result<QueryResult, AdapterError> {
        let display = relation.display();
        self.appends.lock().unwrap().push(display.clone());
        self.append_sqls.lock().unwrap().push(sql.to_string());
        self.existing.lock().unwrap().insert(display);
        Ok(QueryResult {
            query_id: Some("append-query".to_string()),
            ..Default::default()
        })
    }

    async fn load_csv(
        &self,
        relation: &Relation,
        path: &Path,
    ) -> Result<QueryResult, AdapterError> {
        let display = relation.display();
        let attempt = {
            let mut counts = self.attempt_counts.lock().unwrap();
            let count = counts.entry(display.clone()).or_default();
            *count += 1;
            *count
        };
        if let Some(spec) = self.fail_modes.lock().unwrap().get(&display).cloned() {
            if spec.times.is_none_or(|times| attempt <= times) {
                return Err(spec.error);
            }
        }
        if self.fail_loads.lock().unwrap().contains(&display) {
            return Err(AdapterError::new(
                "FAKE001",
                format!("simulated seed failure for {display}"),
            ));
        }
        self.loaded_csvs
            .lock()
            .unwrap()
            .push(format!("{display} <- {}", path.display()));
        self.existing.lock().unwrap().insert(display);
        Ok(QueryResult {
            query_id: Some("load-csv".to_string()),
            ..Default::default()
        })
    }

    async fn merge(
        &self,
        relation: &Relation,
        _key_columns: &[String],
        _sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        let display = relation.display();
        self.merges.lock().unwrap().push(display.clone());
        self.existing.lock().unwrap().insert(display);
        Ok(QueryResult {
            query_id: Some("merge-query".to_string()),
            ..Default::default()
        })
    }

    async fn replace_partitions(
        &self,
        relation: &Relation,
        _partition_columns: &[String],
        sql: &str,
    ) -> Result<QueryResult, AdapterError> {
        self.write_sqls.lock().unwrap().push(sql.to_string());
        let display = relation.display();
        self.replaced_partitions
            .lock()
            .unwrap()
            .push(display.clone());
        self.existing.lock().unwrap().insert(display);
        Ok(QueryResult {
            query_id: Some("replace-partitions-query".to_string()),
            ..Default::default()
        })
    }

    async fn cancel(&self, query_id: &str) -> Result<(), AdapterError> {
        self.cancelled.lock().unwrap().insert(query_id.to_string());
        self.in_flight.lock().unwrap().remove(query_id);
        Ok(())
    }

    fn track_attempt(&self) -> Option<Arc<dyn Adapter>> {
        Some(Arc::new(self.attempt_view()))
    }

    fn in_flight_queries(&self) -> Vec<String> {
        self.in_flight.lock().unwrap().iter().cloned().collect()
    }

    async fn relation_columns(&self, relation: &Relation) -> Result<Vec<ColumnInfo>, AdapterError> {
        self.metadata_probe("relation_columns").await;
        if let Some(columns) = self
            .relation_columns
            .lock()
            .unwrap()
            .get(&relation.display())
            .cloned()
        {
            return Ok(columns);
        }
        Ok(self.columns.lock().unwrap().clone())
    }

    async fn relation_columns_many(
        &self,
        relations: &[Relation],
    ) -> Vec<Result<Vec<ColumnInfo>, AdapterError>> {
        if relations.is_empty() {
            return Vec::new();
        }
        self.metadata_probe("relation_columns_many").await;
        relations
            .iter()
            .map(|relation| {
                Ok(self
                    .relation_columns
                    .lock()
                    .unwrap()
                    .get(&relation.display())
                    .cloned()
                    .unwrap_or_else(|| self.columns.lock().unwrap().clone()))
            })
            .collect()
    }

    /// The `catalogs_unmanaged` flag plays a non-provisioning adapter
    /// (like DuckDB) — read-only resolution consults the same answer.
    fn supports_catalog_provisioning(&self) -> bool {
        !self.catalogs_unmanaged.load(Ordering::SeqCst)
    }

    async fn ensure_catalog(
        &self,
        request: &CatalogRequest,
    ) -> Result<CatalogStatus, AdapterError> {
        if self.catalogs_unmanaged.load(Ordering::SeqCst)
            || request.reference.is_none()
            || request.nessie_uri.is_none()
        {
            return Ok(CatalogStatus::Unmanaged);
        }
        let mut catalogs = self.catalogs.lock().unwrap();
        if catalogs.insert(request.catalog.clone()) {
            Ok(CatalogStatus::Created)
        } else {
            Ok(CatalogStatus::Unverified)
        }
    }

    async fn drop_catalog(&self, catalog: &str) -> Result<(), AdapterError> {
        self.catalogs.lock().unwrap().remove(catalog);
        self.execute(&format!(
            "DROP CATALOG IF EXISTS \"{}\"",
            catalog.replace('"', "\"\"")
        ))
        .await?;
        Ok(())
    }

    async fn ensure_schema(&self, _relation: &Relation) -> Result<(), AdapterError> {
        Ok(())
    }

    async fn source_state(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        Ok(self
            .source_states
            .lock()
            .unwrap()
            .get(&relation.display())
            .cloned())
    }

    async fn output_identity(&self, relation: &Relation) -> Result<Option<String>, AdapterError> {
        self.metadata_probe("output_identity").await;
        Ok(self
            .output_identities
            .lock()
            .unwrap()
            .get(&relation.display())
            .cloned())
    }

    async fn partition_counts(
        &self,
        _relation: &Relation,
        _partition_columns: &[String],
    ) -> Result<Option<Vec<(String, i64)>>, AdapterError> {
        Ok(None)
    }
}

fn model(name: &str, sql: &str) -> SemanticModel {
    SemanticModel::in_memory(ModelId::parse(name).unwrap(), sql)
}

fn project_with_tests() -> Compilation {
    let mut project = SemanticProject::in_memory(vec![
        model("assay.raw", "select * from external.raw_assay_results"),
        model("assay.results", "select * from assay.raw"),
        model("reporting.monthly", "select * from assay.results"),
        model("analytics.d", "select * from external.d"),
        model("analytics.e", "select * from analytics.d"),
    ]);
    project.tests = vec![
        SemanticTest {
            id: TestId::new("results_positive"),
            sql: "select * from assay.results where result < 0".to_string(),
            origin: ModelOrigin::in_memory(),
        },
        SemanticTest {
            id: TestId::new("raw_not_null"),
            sql: "select * from assay.raw where sample_id is null".to_string(),
            origin: ModelOrigin::in_memory(),
        },
    ];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

async fn plan_all(compilation: &Compilation, adapter: Arc<FakeAdapter>) -> Plan {
    let selected = Selection::all(compilation);
    Planner::new(adapter, None)
        .plan(compilation, &selected, None, &PlanOptions::default())
        .await
        .expect("plan succeeds")
}

/// A state-aware plan — materialisation history shapes skip/cached
/// decisions, unlike [`plan_all`] which always builds.
async fn plan_all_with_state(
    compilation: &Compilation,
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    environment: Option<String>,
) -> Plan {
    let selected = Selection::all(compilation);
    Planner::new(adapter, Some(state))
        .plan(compilation, &selected, environment, &PlanOptions::default())
        .await
        .expect("plan succeeds")
}

/// Drive `apply` in a background task and abort it `after` — the closest a
/// test gets to a killed process: the run record stays `running` with
/// whatever progress landed. Returns the interrupted run's id.
async fn interrupt_apply(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    plan: &Plan,
    options: RunOptions,
    after: Duration,
) -> String {
    let handle = {
        let runner = Runner::new(adapter, Some(state.clone()));
        let compilation = compilation.clone();
        let plan = plan.clone();
        tokio::spawn(async move { runner.apply(&compilation, &plan, &options).await })
    };
    tokio::time::sleep(after).await;
    handle.abort();
    let _ = handle.await;
    state
        .runs()
        .unwrap()
        .into_iter()
        .find(|run| run.status == ExecutionStatus::Running)
        .expect("an interrupted run stays running")
        .run_id
}

#[tokio::test]
async fn executes_in_dependency_order_and_runs_tests() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let plan = plan_all(&compilation, adapter.clone()).await;
    assert!(!plan.blocked);
    assert_eq!(plan.model_count(), 5);
    assert_eq!(plan.test_count(), 2);

    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .expect("run succeeds");

    assert_eq!(result.status, ExecutionStatus::Passed);
    assert!(result
        .models
        .iter()
        .all(|model| model.status == ExecutionStatus::Passed));
    assert_eq!(result.tests.len(), 2);
    assert!(result
        .tests
        .iter()
        .all(|test| test.status == ExecutionStatus::Passed));

    // Dependencies are created before dependents.
    let created = adapter.created.lock().unwrap().clone();
    let position = |needle: &str| created.iter().position(|value| value == needle).unwrap();
    assert!(position("assay.raw") < position("assay.results"));
    assert!(position("assay.results") < position("reporting.monthly"));
    assert!(position("analytics.d") < position("analytics.e"));
}

#[tokio::test]
async fn upstream_failure_blocks_dependents_but_not_independent_branches() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::failing("assay.results"));
    let plan = plan_all(&compilation, adapter.clone()).await;

    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .expect("run completes");

    let status = |name: &str| {
        result
            .models
            .iter()
            .find(|model| model.model == name)
            .map(|model| model.status)
            .unwrap()
    };
    assert_eq!(status("assay.raw"), ExecutionStatus::Passed);
    assert_eq!(status("assay.results"), ExecutionStatus::Failed);
    assert_eq!(status("reporting.monthly"), ExecutionStatus::Blocked);
    assert_eq!(status("analytics.d"), ExecutionStatus::Passed);
    assert_eq!(status("analytics.e"), ExecutionStatus::Passed);
    assert_eq!(result.status, ExecutionStatus::Failed);
}

#[tokio::test]
async fn failing_tests_fail_the_run() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(1);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert!(result
        .tests
        .iter()
        .all(|test| test.status == ExecutionStatus::Failed));
    // A host needs the query as it ran to show the violating rows.
    assert!(result
        .tests
        .iter()
        .all(|test| test.sql.as_deref().is_some_and(|sql| !sql.is_empty())));
}

#[tokio::test]
async fn bounded_concurrency_is_respected() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::with_delay(30));
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                concurrency: 2,
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        adapter.max_concurrent.load(Ordering::SeqCst) <= 2,
        "max concurrency was {}",
        adapter.max_concurrent.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn persists_run_history_and_writes_artifacts() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let plan = plan_all(&compilation, adapter.clone()).await;

    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();

    let runs = state.runs().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run_id, result.run_id);

    let directory = tempfile::tempdir().unwrap();
    let writer = ArtifactWriter::new(directory.path());
    writer.write_project(&compilation).unwrap();
    writer.write_plan(&plan).unwrap();
    writer.write_run(&result).unwrap();
    for name in [
        "manifest.json",
        "graph.json",
        "lineage.json",
        "openlineage.json",
        "plan.json",
        "run.json",
    ] {
        assert!(
            directory.path().join(name).is_file(),
            "missing artifact {name}"
        );
    }

    // `openlineage.json` carries the exported design-time document: a flat
    // array of spec-valid OpenLineage events (a valid batch payload).
    let document: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(directory.path().join("openlineage.json")).unwrap(),
    )
    .unwrap();
    let events = document["document"].as_array().expect("event array");
    assert!(!events.is_empty());
    assert!(events.iter().all(|event| {
        event["eventTime"].is_string()
            && event["producer"] == "https://github.com/phlohouse/phlo-transform"
            && event["schemaURL"].is_string()
    }));
    assert!(events.iter().any(|event| event.get("job").is_some()));
    assert!(events.iter().any(|event| event.get("dataset").is_some()));
}

#[tokio::test]
async fn cancellation_marks_unfinished_models_cancelled() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::with_delay(80));
    let plan = plan_all(&compilation, adapter.clone()).await;

    let cancel = CancelHandle::default();
    let cancel_signal = cancel.clone();
    let runner = Runner::new(adapter.clone(), None);
    let options = RunOptions {
        concurrency: 1,
        run_tests: false,
        cancel: cancel.clone(),
        ..Default::default()
    };

    let handle = tokio::spawn(async move { runner.apply(&compilation, &plan, &options).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel_signal.cancel();

    let result = handle.await.unwrap().unwrap();
    assert_eq!(result.status, ExecutionStatus::Cancelled);
    assert!(
        result
            .models
            .iter()
            .any(|model| model.status == ExecutionStatus::Cancelled),
        "{:?}",
        result.models
    );
    assert!(
        result
            .tests
            .iter()
            .all(|test| test.status != ExecutionStatus::Passed),
        "tests should not pass after cancellation"
    );
}

#[tokio::test]
async fn state_aware_second_run_skips_unchanged_models() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let selected = Selection::all(&compilation);
    let environment = Some("dev".to_string());

    let first = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        first
            .models
            .iter()
            .all(|model| model.action == PlanAction::Build),
        "{:?}",
        first.models
    );

    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let run = runner
        .apply(
            &compilation,
            &first,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(run.status, ExecutionStatus::Passed);

    let second = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        second
            .models
            .iter()
            .all(|model| model.action == PlanAction::Skip),
        "{:?}",
        second.models
    );

    let rerun = runner
        .apply(
            &compilation,
            &second,
            &RunOptions {
                environment,
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        rerun
            .models
            .iter()
            .all(|model| model.status == ExecutionStatus::Skipped),
        "{:?}",
        rerun.models
    );
}

#[tokio::test]
async fn stale_plan_is_rejected() {
    let first_compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    let plan = plan_all(&first_compilation, adapter.clone()).await;

    // A different workspace (changed SQL) makes the plan stale.
    let mut changed = SemanticProject::in_memory(vec![
        model("assay.raw", "select 1 as id"),
        model("assay.results", "select * from assay.raw"),
    ]);
    changed.tests = Vec::new();
    let changed_compilation = compile(&changed);
    assert!(changed_compilation.is_ok());

    let runner = Runner::new(adapter, None);
    let error = runner
        .apply(&changed_compilation, &plan, &RunOptions::default())
        .await
        .expect_err("stale plan rejected");
    assert!(matches!(
        error,
        phlo_transform_engine::EngineError::StalePlan(_)
    ));
}

fn incremental_model(sql: &str, key: &str) -> SemanticModel {
    let mut model = model("assay.events", sql);
    model.config.materialization = Materialization::Incremental;
    model.config.incremental = Some(IncrementalStrategy::Key {
        columns: vec![key.to_string()],
    });
    model
}

fn compile_models(models: Vec<SemanticModel>) -> Compilation {
    let compilation = compile(&SemanticProject::in_memory(models));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

#[tokio::test]
async fn incremental_key_bootstraps_then_merges() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let environment = Some("dev".to_string());

    let first = compile_models(vec![incremental_model("select 1 as id, 10 as value", "id")]);
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Bootstrap is a full create.
    assert_eq!(adapter.created.lock().unwrap().len(), 1);
    assert!(adapter.merges.lock().unwrap().is_empty());

    // Changed SQL, same key: merge instead of full rebuild.
    let second = compile_models(vec![incremental_model("select 2 as id, 20 as value", "id")]);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &second,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(plan.models[0].action, PlanAction::Build);
    assert!(!plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &second,
            &plan,
            &RunOptions {
                environment,
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(adapter.merges.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn changing_incremental_key_requires_full_rebuild() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let environment = Some("dev".to_string());

    let first = compile_models(vec![incremental_model("select 1 as id, 10 as value", "id")]);
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let second = compile_models(vec![incremental_model(
        "select 1 as id, 10 as value",
        "value",
    )]);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(&second, &selected, environment, &PlanOptions::default())
        .await
        .unwrap();
    assert!(plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    assert!(plan.models[0]
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::IncrementalChange));
}

#[tokio::test]
async fn cache_reuse_across_environments_is_reported_as_cached() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    // A physical fingerprint per output — a cache hit needs the relation to
    // still hold what the other environment wrote.
    for model in &compilation.models {
        adapter.set_output_identity(&model.target.display(), "snap:1");
    }
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let selected = Selection::all(&compilation);

    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // `prod` has no recorded materialisation, but the exact desired versions
    // exist in `dev`, so they are cache candidates.
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("prod".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        plan.models
            .iter()
            .all(|model| model.action == PlanAction::Cached),
        "{:?}",
        plan.models
            .iter()
            .map(|model| (model.id.as_str(), model.action))
            .collect::<Vec<_>>()
    );
}

/// Materialise a single-model project under `dev` on the fake adapter, then
/// hand back the recorded version so tests can vary the record.
async fn dev_materialised(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
) -> (Compilation, phlo_transform_core::ModelVersion, String) {
    let project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    for model in &compilation.models {
        adapter.set_output_identity(&model.target.display(), "snap:dev");
    }
    let selected = Selection::all(&compilation);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let record = state
        .materialized_version("assay.results", Some("dev"))
        .unwrap()
        .expect("dev record");
    (compilation, record.version, record.target)
}

/// Re-record `version` under `dev` with a different physical target, adapter
/// or output fingerprint, then plan `prod` and return the planned
/// action/reason.
async fn plan_prod_after(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    version: phlo_transform_core::ModelVersion,
    target: &str,
    record_adapter: Option<&str>,
    output_identity: Option<&str>,
) -> Plan {
    state
        .record_materialized(&MaterializedRecord {
            model_id: "assay.results".to_string(),
            environment: Some("dev".to_string()),
            version,
            detail: None,
            target: target.to_string(),
            incremental_strategy: None,
            incremental_key: None,
            adapter: record_adapter.map(str::to_string),
            output_identity: output_identity.map(str::to_string),
            contract: None,
            effective_key: None,
            run_id: "run-dev".to_string(),
            materialized_at: "t".to_string(),
        })
        .unwrap();
    plan_all_with_state(compilation, adapter, state, Some("prod".to_string())).await
}

/// The Nessie case: `dev`'s record names the same content slot under its
/// own catalog binding. Version equality already proves the model is
/// identical; the live identity read through *this* environment's target
/// proves the bytes are visible here. That is a cache hit.
#[tokio::test]
async fn cache_reuse_matches_across_catalogs_on_the_same_content_slot() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, _target) = dev_materialised(adapter.clone(), state.clone()).await;

    let plan = plan_prod_after(
        adapter,
        state,
        &compilation,
        version,
        "other_catalog.assay.results",
        Some("fake"),
        Some("snap:dev"),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Cached, "{:?}", model.reasons);
    let reuse = model
        .reuse
        .as_ref()
        .expect("a cached action carries its source");
    assert_eq!(reuse.environment.as_deref(), Some("dev"));
    assert_eq!(reuse.target, "other_catalog.assay.results");
    assert_eq!(reuse.output_identity, "snap:dev");
    assert_eq!(reuse.run_id, "run-dev");
}

/// A same-version record pointing at a genuinely different content slot
/// (another schema/table) cannot vouch for this target — defensive, since
/// the version hash already pins the slot, but a malformed or legacy record
/// must still fail closed.
#[tokio::test]
async fn cache_reuse_rejects_a_different_content_slot() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, _target) = dev_materialised(adapter.clone(), state.clone()).await;

    let plan = plan_prod_after(
        adapter,
        state,
        &compilation,
        version,
        "other_schema.other_table",
        Some("fake"),
        Some("snap:dev"),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

#[tokio::test]
async fn cache_reuse_requires_same_adapter() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    let plan = plan_prod_after(
        adapter,
        state,
        &compilation,
        version,
        &target,
        Some("trino"),
        Some("snap:dev"),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

#[tokio::test]
async fn cache_reuse_rejects_unrecorded_adapter() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    // A legacy row without adapter metadata cannot vouch for reuse either.
    let plan = plan_prod_after(
        adapter,
        state,
        &compilation,
        version,
        &target,
        None,
        Some("snap:dev"),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

#[tokio::test]
async fn materialisation_by_another_adapter_rebuilds() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    // The current environment's own record was produced by a different
    // engine: same bits recorded, different execution semantics.
    state
        .record_materialized(&MaterializedRecord {
            model_id: "assay.results".to_string(),
            environment: Some("prod".to_string()),
            version,
            detail: None,
            target,
            incremental_strategy: None,
            incremental_key: None,
            adapter: Some("trino".to_string()),
            output_identity: None,
            contract: None,
            effective_key: None,
            run_id: "run-prod".to_string(),
            materialized_at: "t".to_string(),
        })
        .unwrap();
    let plan = plan_all_with_state(&compilation, adapter, state, Some("prod".to_string())).await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::AdapterChange));
}

#[tokio::test]
async fn materialisation_by_an_unrecorded_adapter_rebuilds() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    // A legacy row carries no adapter identity: the version hash alone
    // cannot prove this engine produced the bytes — fail closed.
    state
        .record_materialized(&MaterializedRecord {
            model_id: "assay.results".to_string(),
            environment: Some("prod".to_string()),
            version,
            detail: None,
            target,
            incremental_strategy: None,
            incremental_key: None,
            adapter: None,
            output_identity: Some("snap:dev".to_string()),
            contract: None,
            effective_key: None,
            run_id: "run-prod".to_string(),
            materialized_at: "t".to_string(),
        })
        .unwrap();
    let plan = plan_all_with_state(&compilation, adapter, state, Some("prod".to_string())).await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::AdapterChange));
}

/// The reviewer's scenario: `dev` records v1 on a shared target, a later
/// `qa` run physically overwrites it with v2, and `prod` must not treat the
/// stale v1 record as a cache hit.
#[tokio::test]
async fn cache_hit_requires_the_relation_to_still_hold_the_recorded_output() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    // qa overwrote the table: the recorded `snap:dev` no longer describes
    // what is physically there.
    adapter.set_output_identity(&target, "snap:qa");
    let plan = plan_all_with_state(&compilation, adapter, state, Some("prod".to_string())).await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

#[tokio::test]
async fn cache_hit_rejects_records_without_an_output_fingerprint() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    // Same version, same target, same adapter — but the record never proved
    // what the write produced. Metadata alone is not cache evidence.
    let plan = plan_prod_after(
        adapter,
        state,
        &compilation,
        version,
        &target,
        Some("fake"),
        None,
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

/// `Cached` is real execution semantics, not just a classification: the run
/// issues no model SQL, records the model run as `cached`, and writes the
/// environment's own materialisation record — claiming the producing run's
/// id and timestamp verbatim. The next plan sees the env-local record and
/// skips on it.
#[tokio::test]
async fn a_cached_run_adopts_the_verified_output_into_the_environment() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, version, target) = dev_materialised(adapter.clone(), state.clone()).await;
    let dev_run = state
        .materialized_version("assay.results", Some("dev"))
        .unwrap()
        .expect("dev record")
        .run_id;
    let creates_before = adapter.created.lock().unwrap().len();

    let plan = plan_all_with_state(
        &compilation,
        adapter.clone(),
        state.clone(),
        Some("prod".to_string()),
    )
    .await;
    assert_eq!(plan.models[0].action, PlanAction::Cached);
    let result = Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                environment: Some("prod".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // No physical write happened for the model.
    assert_eq!(adapter.created.lock().unwrap().len(), creates_before);
    let model_result = &result.models[0];
    assert_eq!(model_result.status, ExecutionStatus::Cached);
    assert_eq!(model_result.action, "cached");

    // The environment now has its own record: same version, this
    // environment's target, the verified identity — and the *producing*
    // run's id, not this run's.
    let record = state
        .materialized_version("assay.results", Some("prod"))
        .unwrap()
        .expect("prod adopts a record");
    assert_eq!(record.version.hash, version.hash);
    assert_eq!(record.target, target);
    assert_eq!(record.output_identity.as_deref(), Some("snap:dev"));
    assert_eq!(record.adapter.as_deref(), Some("fake"));
    assert_eq!(record.run_id, dev_run);

    // The next prod plan is a same-environment Skip — the adoption made
    // the reuse durable rather than a repeated cross-env lookup.
    let plan = plan_all_with_state(&compilation, adapter, state, Some("prod".to_string())).await;
    assert_eq!(
        plan.models[0].action,
        PlanAction::Skip,
        "{:?}",
        plan.models[0].reasons
    );
}

/// The plan's cache evidence can go stale before the run executes it — a
/// concurrent writer rewrote the relation. The run must fail closed: the
/// model builds instead of adopting, and the env record this run writes is
/// for the output it actually produced.
#[tokio::test]
async fn a_cached_run_falls_back_to_build_when_identity_drifts() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    let plan = plan_all_with_state(
        &compilation,
        adapter.clone(),
        state.clone(),
        Some("prod".to_string()),
    )
    .await;
    assert_eq!(plan.models[0].action, PlanAction::Cached);

    // Between plan and run, another writer replaced the relation's
    // contents.
    adapter.set_output_identity(&target, "snap:other");
    let result = Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                environment: Some("prod".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let model_result = &result.models[0];
    assert_eq!(
        model_result.status,
        ExecutionStatus::Passed,
        "{:?}",
        model_result
    );
    assert_eq!(model_result.action, "build");
    assert!(model_result
        .reasons
        .iter()
        .any(|reason| reason.contains("cache evidence stale")));

    // The env record reflects what this run built — not the stale source.
    let record = state
        .materialized_version("assay.results", Some("prod"))
        .unwrap()
        .expect("the fallback build records prod state");
    assert_eq!(record.run_id, result.run_id);
    assert_eq!(record.output_identity.as_deref(), Some("snap:other"));
}

/// A version-equal record whose target moved — the catalog re-binding case
/// — adopts when the recorded output verifiably sits at the new target.
/// The environment's record is updated to name the target it now claims.
#[tokio::test]
async fn a_catalog_retarget_adopts_the_visible_output() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, _target) = dev_materialised(adapter.clone(), state.clone()).await;

    // Recompile the same workspace bound to a different catalog — same
    // version, new physical target.
    let mut project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    project.defaults.catalog = Some("phlo_prod".to_string());
    let rebound = compile(&project);
    assert!(rebound.is_ok(), "{:?}", rebound.diagnostics);
    let rebound_model = &rebound.models[0];
    assert_eq!(rebound_model.target.display(), "phlo_prod.assay.results");
    assert_eq!(
        rebound_model.version.hash, compilation.models[0].version.hash,
        "a catalog binding is not model content"
    );

    // The catalog's branch view shows the same physical output.
    adapter
        .existing
        .lock()
        .unwrap()
        .insert("phlo_prod.assay.results".to_string());
    adapter.set_output_identity("phlo_prod.assay.results", "snap:dev");

    let plan = plan_all_with_state(
        &rebound,
        adapter.clone(),
        state.clone(),
        Some("dev".to_string()),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Cached, "{:?}", model.reasons);
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &rebound,
            &plan,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let record = state
        .materialized_version("assay.results", Some("dev"))
        .unwrap()
        .expect("dev record");
    assert_eq!(record.target, "phlo_prod.assay.results");
    assert_eq!(record.output_identity.as_deref(), Some("snap:dev"));
}

/// The same retarget with no provable identity at the new target must
/// rebuild — the record alone cannot vouch for bytes at an address it
/// never described.
#[tokio::test]
async fn a_catalog_retarget_without_verifiable_identity_rebuilds() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, _target) = dev_materialised(adapter.clone(), state.clone()).await;

    let mut project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    project.defaults.catalog = Some("phlo_prod".to_string());
    let rebound = compile(&project);
    assert!(rebound.is_ok(), "{:?}", rebound.diagnostics);
    adapter
        .existing
        .lock()
        .unwrap()
        .insert("phlo_prod.assay.results".to_string());
    // No output identity at the new target — nothing to adopt.

    let plan = plan_all_with_state(
        &rebound,
        adapter.clone(),
        state.clone(),
        Some("dev".to_string()),
    )
    .await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::TargetChange));
    assert_eq!(
        compilation.models[0].version.hash,
        rebound.models[0].version.hash
    );
}

/// The catalog is no longer a version input, so a retarget leaves the
/// version hash identical — staleness must catch it on the physical target
/// instead. A plan inspected against catalog A must never execute against a
/// compilation bound to catalog B: execution binds its targets from the
/// compilation, and an accepted stale plan would land on a relation the
/// plan never named.
#[tokio::test]
async fn a_plan_is_stale_when_the_compilation_retargets_the_model() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, _target) = dev_materialised(adapter.clone(), state.clone()).await;

    // The plan was made against the dev-bound compilation.
    let plan = plan_all_with_state(
        &compilation,
        adapter.clone(),
        state.clone(),
        Some("prod".to_string()),
    )
    .await;

    // The workspace recompiles against another catalog — same content, so
    // the same version; only the physical target moved.
    let mut project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    project.defaults.catalog = Some("phlo_prod".to_string());
    let rebound = compile(&project);
    assert_eq!(
        rebound.models[0].version.hash, compilation.models[0].version.hash,
        "same content — only the binding moved"
    );

    let error = Runner::new(adapter, Some(state))
        .apply(
            &rebound,
            &plan,
            &RunOptions {
                environment: Some("prod".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .expect_err("a retargeted compilation must not take the old plan");
    assert!(matches!(error, EngineError::StalePlan(_)), "{error:?}");
    assert!(error.to_string().contains("target changed"), "{error}");
}

/// Adopting a time-window model copies the source environment's watermark:
/// identical content has the same frontier, so the adopted record must not
/// leave the new environment re-reading history the source already covered.
#[tokio::test]
async fn a_cached_run_adopts_the_source_environments_watermark() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_max_value("2026-09-10 00:00:00.000");
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let provider = events_provider();
    let project = SemanticProject::in_memory(vec![incremental_with(
        "select id, updated_at from external.events",
        IncrementalStrategy::TimeWindow {
            column: "updated_at".to_string(),
            overlap_seconds: None,
        },
    )]);
    let compilation = compile_with_options(&project, &provider, &EmptySourceStateProvider);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    for model in &compilation.models {
        adapter.set_output_identity(&model.target.display(), "snap:dev");
    }

    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    assert_eq!(
        state.watermark("assay.events", Some("dev")).unwrap(),
        Some("2026-09-10 00:00:00.000".to_string())
    );

    let result = run_once(adapter.clone(), state.clone(), &compilation, "prod").await;
    assert_eq!(result.models[0].status, ExecutionStatus::Cached);
    assert_eq!(
        state.watermark("assay.events", Some("prod")).unwrap(),
        Some("2026-09-10 00:00:00.000".to_string()),
        "the adoption must carry the source watermark"
    );
}

/// A schema/row-count `source_state` is not a content identity: an adapter
/// that cannot prove physical output (non-Iceberg Trino, DuckDB) reports no
/// `output_identity`, so its records can never authorise a cross-env hit —
/// even when the weak fingerprint happens to match.
#[tokio::test]
async fn a_weak_source_fingerprint_is_not_cache_evidence() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    let compilation = compile(&project);
    // The adapter reports a weak source_state but proves no output identity.
    for model in &compilation.models {
        adapter.set_source_state(&model.target.display(), "schema:abc");
    }
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let selected = Selection::all(&compilation);
    let dev = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &dev,
            &RunOptions {
                environment: Some("dev".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let plan = plan_all_with_state(&compilation, adapter, state, Some("prod".to_string())).await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::CacheMiss));
}

/// The same adapter's own current-environment record is unaffected: without
/// a recorded identity there is nothing to drift-check against, so a
/// matching version still skips on normal state semantics.
#[tokio::test]
async fn a_record_without_output_identity_keeps_normal_state_semantics() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let project = SemanticProject::in_memory(vec![model("assay.results", "select 1 as id")]);
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let selected = Selection::all(&compilation);
    let dev = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &dev,
            &RunOptions {
                environment: Some("dev".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        state
            .materialized_version("assay.results", Some("dev"))
            .unwrap()
            .and_then(|record| record.output_identity),
        None,
        "the fake adapter proves no identity"
    );

    let plan = plan_all_with_state(&compilation, adapter, state, Some("dev".to_string())).await;
    assert_eq!(plan.models[0].action, PlanAction::Skip);
}

/// Same-environment variant: the record claims this relation holds the
/// version, but the physical fingerprint moved — another writer owns it.
#[tokio::test]
async fn output_drift_invalidates_the_current_environments_record() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let (compilation, _version, target) = dev_materialised(adapter.clone(), state.clone()).await;

    adapter.set_output_identity(&target, "snap:someone-else");
    let plan = plan_all_with_state(&compilation, adapter, state, Some("dev".to_string())).await;
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build, "{:?}", model.reasons);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind == ReasonKind::OutputDrift));
}

/// A run records the version it built only while the relation still holds
/// it. A concurrent writer's overwrite mid-run must not be claimed.
#[tokio::test]
async fn a_concurrent_write_between_build_and_record_is_not_claimed() {
    let compilation = compile(&SemanticProject::in_memory(vec![
        model("main.a", "select 1 as id"),
        model("main.b", "select 2 as id"),
    ]));
    assert!(compilation.is_ok());
    let adapter = Arc::new(FakeAdapter::default());
    for model in &compilation.models {
        adapter.set_output_identity(&model.target.display(), "snap:ours");
    }
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let target_a = compilation
        .model(&ModelId::parse("main.a").unwrap())
        .unwrap()
        .target
        .display();

    // `main.b` builds slowly while a "concurrent writer" overwrites `main.a`.
    adapter.slow_target("main.b", 400);
    let writer = adapter.clone();
    let target_a_moved = target_a.clone();
    let handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(120));
        writer.set_output_identity(&target_a_moved, "snap:theirs");
    });

    let result = Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &plan_all_with_state(&compilation, adapter.clone(), state.clone(), None).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    handle.join().unwrap();

    assert_eq!(result.status, ExecutionStatus::Passed);
    assert!(
        state
            .materialized_version("main.a", None)
            .unwrap()
            .is_none(),
        "a drifted output must not be recorded as ours"
    );
    assert!(result
        .warnings
        .iter()
        .any(|warning| warning.contains("main.a")));
    // The undisturbed model records normally.
    assert!(state
        .materialized_version("main.b", None)
        .unwrap()
        .is_some());
}

/// Two open stores on the same state file write in interleaved loops; the
/// busy timeout must carry them through lock contention rather than erroring.
#[test]
fn concurrent_sqlite_writers_complete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let writer = |path: PathBuf, prefix: &'static str| {
        std::thread::spawn(move || {
            let store = SqliteStateStore::open(&path).unwrap();
            for index in 0..50 {
                store
                    .record_materialized(&MaterializedRecord {
                        model_id: format!("{prefix}.{index}"),
                        environment: None,
                        version: version(&format!("v{index}")),
                        detail: None,
                        target: "cat.s.t".to_string(),
                        incremental_strategy: None,
                        incremental_key: None,
                        adapter: Some("fake".to_string()),
                        output_identity: None,
                        contract: None,
                        effective_key: None,
                        run_id: format!("{prefix}-run"),
                        materialized_at: "t".to_string(),
                    })
                    .unwrap();
            }
        })
    };
    let a = writer(path.clone(), "a");
    let b = writer(path.clone(), "b");
    a.join().unwrap();
    b.join().unwrap();
    let store = SqliteStateStore::open(&path).unwrap();
    assert_eq!(store.materialized_in(None).unwrap().len(), 100);
}

#[tokio::test]
async fn source_state_change_marks_model_for_rebuild() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());

    let build = |snapshot: &str| {
        let mut provider = StaticSourceStateProvider::new();
        provider.insert("external.raw_assay_results", snapshot);
        let project = SemanticProject::in_memory(vec![model(
            "assay.raw",
            "select * from external.raw_assay_results",
        )]);
        let compilation = compile_with_options(&project, &EmptySchemaProvider, &provider);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let first = build("snapshot-1");
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let second = build("snapshot-2");
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &second,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(plan.models[0].action, PlanAction::Build);
    assert!(plan.models[0]
        .reasons
        .iter()
        .any(|r| r.kind == ReasonKind::SourceChange));
}

#[tokio::test]
async fn collects_source_states_from_adapter() {
    let adapter = FakeAdapter::default();
    adapter.set_source_state("external.raw_assay_results", "snap-9");
    let source = SourceId::new(vec![
        "external".to_string(),
        "raw_assay_results".to_string(),
    ])
    .unwrap();

    let provider = collect_source_states(
        &adapter,
        std::slice::from_ref(&source),
        &[],
        None,
        Some("default"),
    )
    .await;
    assert_eq!(provider.source_state(&source).as_deref(), Some("snap-9"));
}

fn incremental_with(sql: &str, strategy: IncrementalStrategy) -> SemanticModel {
    let mut model = model("assay.events", sql);
    model.config.materialization = Materialization::Incremental;
    model.config.incremental = Some(strategy);
    model
}

fn events_provider() -> StaticSchemaProvider {
    let mut provider = StaticSchemaProvider::new();
    provider.insert(
        "external.events",
        RelationSchema::new(vec![
            SchemaColumn {
                name: "id".to_string(),
                data_type: DataType::BigInt,
                nullability: Nullability::NotNull,
            },
            SchemaColumn {
                name: "updated_at".to_string(),
                data_type: DataType::Timestamp,
                nullability: Nullability::Nullable,
            },
        ]),
    );
    provider
}

async fn run_once(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    environment: &str,
) -> phlo_transform_engine::RunResult {
    let selected = Selection::all(compilation);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            compilation,
            &selected,
            Some(environment.to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter, Some(state))
        .apply(
            compilation,
            &plan,
            &RunOptions {
                environment: Some(environment.to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn incremental_partition_replaces_after_bootstrap() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());

    let first = compile_models(vec![incremental_with(
        "select 1 as id, DATE '2026-09-10' as d",
        IncrementalStrategy::Partition {
            columns: vec!["d".to_string()],
        },
    )]);
    run_once(adapter.clone(), state.clone(), &first, "dev").await;
    assert_eq!(adapter.created.lock().unwrap().len(), 1);
    assert!(adapter.replaced_partitions.lock().unwrap().is_empty());

    let second = compile_models(vec![incremental_with(
        "select 1 as id, DATE '2026-09-10' as d \
         union all select 2, DATE '2026-09-11'",
        IncrementalStrategy::Partition {
            columns: vec!["d".to_string()],
        },
    )]);
    let selected = Selection::all(&second);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &second,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(!plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    run_once(adapter.clone(), state.clone(), &second, "dev").await;
    assert_eq!(adapter.replaced_partitions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn incremental_time_window_uses_watermark() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_max_value("2026-09-10 00:00:00.000");
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let provider = events_provider();

    let build = |sql: &str| {
        let project = SemanticProject::in_memory(vec![incremental_with(
            sql,
            IncrementalStrategy::TimeWindow {
                column: "updated_at".to_string(),
                overlap_seconds: None,
            },
        )]);
        let compilation = compile_with_options(&project, &provider, &EmptySourceStateProvider);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let first = build("select id, updated_at from external.events");
    run_once(adapter.clone(), state.clone(), &first, "dev").await;
    assert_eq!(
        state.watermark("assay.events", Some("dev")).unwrap(),
        Some("2026-09-10 00:00:00.000".to_string())
    );

    let second = build("select id, updated_at from external.events where id > 0");
    run_once(adapter.clone(), state.clone(), &second, "dev").await;
    let appends = adapter.append_sqls.lock().unwrap().clone();
    assert_eq!(appends.len(), 1, "{appends:?}");
    assert!(appends[0].contains("CAST("), "{}", appends[0]);
    assert!(appends[0].contains("updated_at"), "{}", appends[0]);
}

#[tokio::test]
async fn schema_removal_forces_full_rebuild() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let provider = events_provider();

    let build = |sql: &str| {
        let project =
            SemanticProject::in_memory(vec![incremental_with(sql, IncrementalStrategy::Append)]);
        let compilation = compile_with_options(&project, &provider, &EmptySourceStateProvider);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let first = build("select id, updated_at from external.events");
    run_once(adapter.clone(), state.clone(), &first, "dev").await;

    // The target now has an extra legacy column that the desired schema drops.
    adapter.set_columns(vec![
        ColumnInfo {
            name: "id".to_string(),
            data_type: "bigint".to_string(),
            nullable: false,
        },
        ColumnInfo {
            name: "legacy".to_string(),
            data_type: "varchar".to_string(),
            nullable: true,
        },
    ]);

    let second = build("select id, updated_at from external.events where id > 0");
    let selected = Selection::all(&second);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &second,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    assert!(plan.models[0]
        .reasons
        .iter()
        .any(|r| r.kind == ReasonKind::SchemaChange));
}

#[tokio::test]
async fn time_window_overlap_widens_the_predicate() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_max_value("2026-09-10 00:00:00.000");
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let provider = events_provider();

    let build = |sql: &str| {
        let project = SemanticProject::in_memory(vec![incremental_with(
            sql,
            IncrementalStrategy::TimeWindow {
                column: "updated_at".to_string(),
                overlap_seconds: Some(3600),
            },
        )]);
        compile_with_options(&project, &provider, &EmptySourceStateProvider)
    };

    let first = build("select id, updated_at from external.events");
    run_once(adapter.clone(), state.clone(), &first, "dev").await;
    let second = build("select id, updated_at from external.events where id > 0");
    run_once(adapter.clone(), state.clone(), &second, "dev").await;

    let appends = adapter.append_sqls.lock().unwrap().clone();
    assert_eq!(appends.len(), 1, "{appends:?}");
    assert!(
        appends[0].contains("INTERVAL '3600' SECOND"),
        "{}",
        appends[0]
    );
}

/// A model reading a seed relation plans the CSV load first, then skips it
/// once the recorded content hash matches.
#[tokio::test]
async fn seed_loads_before_models_and_skips_when_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();

    let mut project = SemanticProject::in_memory(vec![model(
        "main.stg_events",
        "select * from raw.raw_events",
    )]);
    project.workspace_root = Some(dir.path().to_path_buf());
    project.seeds = vec![SemanticSeed {
        name: "raw_events".to_string(),
        path: PathBuf::from("seeds/raw_events.csv"),
        schema: Some("raw".to_string()),
        content_hash: "hash-v1".to_string(),
        columns: vec!["id".to_string(), "status".to_string()],
    }];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let result = run_once(adapter.clone(), state.clone(), &compilation, "dev").await;

    assert_eq!(result.status, ExecutionStatus::Passed);
    assert_eq!(result.seeds.len(), 1);
    assert_eq!(result.seeds[0].status, ExecutionStatus::Passed);
    let loaded = adapter.loaded_csvs.lock().unwrap().clone();
    assert_eq!(loaded.len(), 1);
    assert!(loaded[0].starts_with("raw.raw_events <- "), "{loaded:?}");
    assert!(loaded[0].ends_with("seeds/raw_events.csv"), "{loaded:?}");

    // Second plan: relation exists and the recorded hash matches → Skip.
    let selected = Selection::all(&compilation);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(plan.seeds.len(), 1);
    assert_eq!(plan.seeds[0].action, PlanAction::Skip);
}

/// A seed read only through an ephemeral chain is still planned and loaded.
/// Ephemeral models are filtered out of the execution order, but their
/// source reads are inlined into dependents — seed discovery must look at
/// `planned_ids`, not the filtered order.
#[tokio::test]
async fn seed_read_through_ephemeral_chain_is_loaded() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();

    let mut staged = model(
        "main.stg_seed_events",
        "select * from raw.raw_events where status = 'placed'",
    );
    staged.config.materialization = Materialization::Ephemeral;
    let mut named = model("main.stg_named", "select * from main.stg_seed_events");
    named.config.materialization = Materialization::Ephemeral;
    let events = model("main.events", "select * from main.stg_named");

    let mut project = SemanticProject::in_memory(vec![staged, named, events]);
    project.workspace_root = Some(dir.path().to_path_buf());
    project.seeds = vec![SemanticSeed {
        name: "raw_events".to_string(),
        path: PathBuf::from("seeds/raw_events.csv"),
        schema: Some("raw".to_string()),
        content_hash: "hash-v1".to_string(),
        columns: vec!["id".to_string(), "status".to_string()],
    }];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());

    let selected = Selection::all(&compilation);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    // The ephemeral chain is inlined into `main.events`: only the
    // materialised model is planned, and the seed it transitively reads
    // is loaded.
    assert_eq!(plan.model_count(), 1);
    assert_eq!(plan.seeds.len(), 1, "{:?}", plan.seeds);
    assert_eq!(plan.seeds[0].name, "raw_events");

    let result = run_once(adapter.clone(), state, &compilation, "dev").await;
    assert_eq!(result.status, ExecutionStatus::Passed);
    let loaded = adapter.loaded_csvs.lock().unwrap().clone();
    assert_eq!(loaded.len(), 1, "{loaded:?}");
    assert!(loaded[0].starts_with("raw.raw_events <- "), "{loaded:?}");
    let created = adapter.created.lock().unwrap().clone();
    assert_eq!(created, vec!["main.events"], "{created:?}");
}

/// A changed CSV content hash re-plans the seed as a Build.
#[tokio::test]
async fn seed_content_change_replans_the_load() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(dir.path().join("seeds/raw_events.csv"), "id,status\n").unwrap();

    let build = |hash: &str| {
        let mut project = SemanticProject::in_memory(vec![model(
            "main.stg_events",
            "select * from raw.raw_events",
        )]);
        project.workspace_root = Some(dir.path().to_path_buf());
        project.seeds = vec![SemanticSeed {
            name: "raw_events".to_string(),
            path: PathBuf::from("seeds/raw_events.csv"),
            schema: Some("raw".to_string()),
            content_hash: hash.to_string(),
            columns: vec!["id".to_string(), "status".to_string()],
        }];
        let compilation = compile(&project);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    run_once(adapter.clone(), state.clone(), &build("hash-v1"), "dev").await;

    let selected = Selection::all(&build("hash-v2"));
    let compilation = build("hash-v2");
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(plan.seeds[0].action, PlanAction::Build);
}

/// A failed seed load blocks the models reading it (and their dependents)
/// instead of running them against a stale seed table.
#[tokio::test]
async fn failed_seed_load_blocks_dependent_models() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();

    let mut project = SemanticProject::in_memory(vec![
        model("main.stg_events", "select * from raw.raw_events"),
        model("main.daily", "select * from main.stg_events"),
        model("main.independent", "select * from external.other"),
    ]);
    project.workspace_root = Some(dir.path().to_path_buf());
    project.seeds = vec![SemanticSeed {
        name: "raw_events".to_string(),
        path: PathBuf::from("seeds/raw_events.csv"),
        schema: Some("raw".to_string()),
        content_hash: "hash-v1".to_string(),
        columns: vec!["id".to_string(), "status".to_string()],
    }];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    adapter
        .fail_loads
        .lock()
        .unwrap()
        .insert("raw.raw_events".to_string());
    // A stale seed table still exists — the models must not read it.
    adapter
        .existing
        .lock()
        .unwrap()
        .insert("raw.raw_events".to_string());

    let result = run_once(
        adapter.clone(),
        Arc::new(SqliteStateStore::in_memory().unwrap()),
        &compilation,
        "dev",
    )
    .await;

    assert_eq!(result.seeds[0].status, ExecutionStatus::Failed);
    assert_eq!(result.status, ExecutionStatus::Failed);
    let status = |name: &str| {
        result
            .models
            .iter()
            .find(|model| model.model == name)
            .map(|model| model.status)
            .unwrap()
    };
    assert_eq!(status("main.stg_events"), ExecutionStatus::Blocked);
    assert_eq!(status("main.daily"), ExecutionStatus::Blocked);
    assert_eq!(status("main.independent"), ExecutionStatus::Passed);
    let created = adapter.created.lock().unwrap().clone();
    assert!(
        !created
            .iter()
            .any(|target| target == "main.stg_events" || target == "main.daily"),
        "{created:?}"
    );
}

/// A seed that only feeds a test (no downstream model) is still planned and
/// loaded first; when the load fails the test is skipped instead of reading
/// a stale table.
#[tokio::test]
async fn seed_tests_pull_the_seed_into_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();

    let build = || {
        let mut project = SemanticProject::in_memory(vec![model(
            "main.independent",
            "select * from external.other",
        )]);
        project.workspace_root = Some(dir.path().to_path_buf());
        project.seeds = vec![SemanticSeed {
            name: "raw_events".to_string(),
            path: PathBuf::from("seeds/raw_events.csv"),
            schema: Some("raw".to_string()),
            content_hash: "hash-v1".to_string(),
            columns: vec!["id".to_string(), "status".to_string()],
        }];
        project.tests = vec![SemanticTest {
            id: TestId::new("seed_has_no_nulls"),
            sql: "select * from raw.raw_events where id is null".to_string(),
            origin: ModelOrigin::in_memory(),
        }];
        let compilation = compile(&project);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    // The seed is planned even though no model reads it.
    let compilation = build();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let plan = plan_all(&compilation, adapter.clone()).await;
    assert_eq!(plan.seeds.len(), 1);
    assert_eq!(plan.seeds[0].name, "raw_events");
    assert_eq!(plan.seeds[0].action, PlanAction::Build);
    assert_eq!(plan.tests.len(), 1);

    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .expect("run succeeds");
    let loaded = adapter.loaded_csvs.lock().unwrap().clone();
    assert_eq!(loaded.len(), 1);
    assert_eq!(result.tests.len(), 1);
    assert_eq!(result.tests[0].status, ExecutionStatus::Passed);

    // A failed load blocks the test — it never reads a stale table.
    let compilation = build();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter
        .fail_loads
        .lock()
        .unwrap()
        .insert("raw.raw_events".to_string());
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .expect("run succeeds");
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert_eq!(result.tests.len(), 1);
    assert_eq!(result.tests[0].status, ExecutionStatus::Blocked);
    assert_eq!(
        result.tests[0].failure.as_ref().unwrap().category,
        FailureCategory::Dependency
    );
    // The model that does not read the seed still ran.
    assert!(result
        .models
        .iter()
        .any(|model| model.status == ExecutionStatus::Passed));
}

/// The second plan after a run is all Skip with an `unchanged` reason; the
/// same plan with `force` is all Build with a `forced` reason.
#[tokio::test]
async fn skips_explain_unchanged_and_force_overrides() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let selected = Selection::all(&compilation);
    let environment = Some("dev".to_string());

    let first = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &compilation,
            &first,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let second = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    for model in &second.models {
        assert_eq!(model.action, PlanAction::Skip);
        assert!(
            model
                .reasons
                .iter()
                .any(|reason| reason.kind == ReasonKind::Unchanged),
            "{:?}",
            model.reasons
        );
    }

    let forced = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &compilation,
            &selected,
            environment,
            &PlanOptions {
                force: true,
                ..PlanOptions::default()
            },
        )
        .await
        .unwrap();
    for model in &forced.models {
        assert_eq!(model.action, PlanAction::Build);
        assert!(
            model
                .reasons
                .iter()
                .any(|reason| reason.kind == ReasonKind::Forced),
            "{:?}",
            model.reasons
        );
    }
}

/// Selecting one model pulls its dependencies into the plan with
/// `dependency` membership and a reason naming the requiring model.
#[tokio::test]
async fn dependency_closure_membership_is_explained() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    let set =
        SelectorSet::parse(&["reporting.monthly".to_string()], &[], &[], false, false).unwrap();
    let selection = resolve_selection(&compilation, &set, None).unwrap();

    let plan = Planner::new(adapter, None)
        .plan(&compilation, &selection, None, &PlanOptions::default())
        .await
        .unwrap();

    let by_id: BTreeMap<&str, _> = plan
        .models
        .iter()
        .map(|model| (model.id.as_str(), model))
        .collect();
    assert_eq!(by_id.len(), 3, "{:?}", by_id.keys());
    assert_eq!(by_id["reporting.monthly"].membership, Membership::Selected);
    assert_eq!(by_id["assay.results"].membership, Membership::Dependency);
    assert_eq!(by_id["assay.raw"].membership, Membership::Dependency);
    assert!(
        by_id["assay.raw"]
            .reasons
            .iter()
            .any(|reason| reason.kind == ReasonKind::SelectedDependency
                && reason.detail.contains("reporting.monthly")),
        "{:?}",
        by_id["assay.raw"].reasons
    );
    assert_eq!(
        plan.selection.matched,
        vec!["reporting.monthly".to_string()]
    );
    assert_eq!(
        plan.selection.required,
        vec!["assay.raw".to_string(), "assay.results".to_string()]
    );
}

/// `model+` pulls dependents in with `expanded` membership and records the
/// responsible term.
#[tokio::test]
async fn downstream_expansion_is_explained() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    let set = SelectorSet::parse(&["assay.results+".to_string()], &[], &[], false, false).unwrap();
    let selection = resolve_selection(&compilation, &set, None).unwrap();

    let plan = Planner::new(adapter, None)
        .plan(&compilation, &selection, None, &PlanOptions::default())
        .await
        .unwrap();

    let by_id: BTreeMap<&str, _> = plan
        .models
        .iter()
        .map(|model| (model.id.as_str(), model))
        .collect();
    // assay.raw is pulled in by dependency closure, reporting.monthly by
    // the `+` expansion.
    assert_eq!(by_id.len(), 3, "{:?}", by_id.keys());
    assert_eq!(by_id["assay.results"].membership, Membership::Selected);
    assert_eq!(by_id["reporting.monthly"].membership, Membership::Expanded);
    assert!(
        by_id["reporting.monthly"]
            .reasons
            .iter()
            .any(|reason| reason.kind == ReasonKind::SelectionExpansion
                && reason.detail.contains("assay.results+")),
        "{:?}",
        by_id["reporting.monthly"].reasons
    );
    assert_eq!(by_id["assay.raw"].membership, Membership::Dependency);
    assert_eq!(
        plan.selection.expanded,
        vec!["reporting.monthly".to_string()]
    );
}

/// `--exclude` wins over dependency closure: the excluded model is not
/// planned, and a warning explains the gap — but only when the excluded
/// relation actually exists to be read.
#[tokio::test]
async fn excluded_dependency_stays_out_and_warns() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    // A previous materialisation of assay.raw exists to read from.
    adapter
        .existing
        .lock()
        .unwrap()
        .insert("assay.raw".to_string());
    let set = SelectorSet::parse(
        &["assay.results".to_string()],
        &["assay.raw".to_string()],
        &[],
        false,
        false,
    )
    .unwrap();
    let selection = resolve_selection(&compilation, &set, None).unwrap();

    let plan = Planner::new(adapter, None)
        .plan(&compilation, &selection, None, &PlanOptions::default())
        .await
        .unwrap();

    assert_eq!(plan.models.len(), 1, "{:?}", plan.models);
    assert_eq!(plan.models[0].id, "assay.results");
    assert_eq!(plan.selection.exclude, vec!["assay.raw".to_string()]);
    assert!(
        plan.warnings
            .iter()
            .any(|warning| warning.contains("excluded model assay.raw")),
        "{:?}",
        plan.warnings
    );
}

/// Excluding a required dependency that was never materialised would
/// schedule a model reading a relation that does not exist — the plan must
/// refuse rather than produce an impossible run.
#[tokio::test]
async fn excluding_a_missing_dependency_fails_the_plan() {
    let compilation = project_with_tests();
    // Fresh adapter: nothing exists.
    let adapter = Arc::new(FakeAdapter::default());
    let set = SelectorSet::parse(
        &["assay.results".to_string()],
        &["assay.raw".to_string()],
        &[],
        false,
        false,
    )
    .unwrap();
    let selection = resolve_selection(&compilation, &set, None).unwrap();

    let error = Planner::new(adapter, None)
        .plan(&compilation, &selection, None, &PlanOptions::default())
        .await
        .expect_err("plan must be rejected");
    assert!(
        matches!(error, phlo_transform_engine::EngineError::InvalidPlan(_)),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("excluded model assay.raw"),
        "{error}"
    );
}

/// Ephemeral models are never materialised, so state-derived `changed`
/// must not report them — otherwise they re-seed `changed+` expansion on
/// every run. An ephemeral edit still surfaces through its dependents'
/// dependency-version input.
#[tokio::test]
async fn changed_models_ignores_ephemeral_models() {
    let adapter = Arc::new(FakeAdapter::default());
    let state: Arc<dyn StateStore> = Arc::new(SqliteStateStore::in_memory().unwrap());
    let environment = Some("dev".to_string());

    // materialised -> ephemeral -> materialised
    let build = |ephemeral_sql: &str| {
        let mut ephemeral = model("assay.stg", ephemeral_sql);
        ephemeral.config.materialization = Materialization::Ephemeral;
        compile_models(vec![
            model("assay.raw", "select 1 as id"),
            ephemeral,
            model("assay.results", "select * from assay.stg"),
        ])
    };

    let first = build("select id from assay.raw");
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    // The ephemeral is never planned itself.
    assert!(plan.models.iter().all(|model| model.id != "assay.stg"));
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // After a clean run nothing is changed — including the ephemeral,
    // which has no recorded version by definition.
    let changed = changed_models(&first, Some(&state), environment.as_deref()).unwrap();
    assert!(changed.is_empty(), "{changed:?}");

    // Editing the ephemeral's SQL changes the downstream materialised
    // model's version without the ephemeral itself appearing.
    let second = build("select id, id * 2 as doubled from assay.raw");
    let changed = changed_models(&second, Some(&state), environment.as_deref()).unwrap();
    let names: BTreeSet<String> = changed.iter().map(|id| id.logical_name()).collect();
    assert_eq!(
        names,
        ["assay.results"].into_iter().map(String::from).collect()
    );
}

/// `changed_models` feeds the `changed` selector: after a run nothing is
/// changed; a SQL edit changes the edited model and — because dependency
/// versions are a version input — its dependent.
#[tokio::test]
async fn changed_models_reflects_recorded_state() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let state: Arc<dyn StateStore> = Arc::new(SqliteStateStore::in_memory().unwrap());
    let environment = Some("dev".to_string());

    let build = |raw_sql: &str| {
        compile_models(vec![
            model("assay.raw", raw_sql),
            model("assay.results", "select * from assay.raw"),
            model("analytics.other", "select 2 as id"),
        ])
    };

    let first = build("select 1 as id");
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let changed = changed_models(&first, Some(&state), environment.as_deref()).unwrap();
    assert!(changed.is_empty(), "{changed:?}");

    let second = build("select 1 as id, 'x' as extra");
    let changed = changed_models(&second, Some(&state), environment.as_deref()).unwrap();
    let names: BTreeSet<String> = changed.iter().map(|id| id.logical_name()).collect();
    assert_eq!(
        names,
        ["assay.raw", "assay.results"]
            .into_iter()
            .map(String::from)
            .collect()
    );
}

/// When an upstream's SQL changes, the dependent's plan reason names the
/// moved input — the `VersionDetail` recorded at materialisation time makes
/// the diff specific rather than "something upstream changed".
#[tokio::test]
async fn dependency_change_reason_names_the_moved_input() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let environment = Some("dev".to_string());

    let build = |raw_sql: &str| {
        compile_models(vec![
            model("assay.raw", raw_sql),
            model("assay.results", "select * from assay.raw"),
        ])
    };

    let first = build("select 1 as id");
    let selected = Selection::all(&first);
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(
            &first,
            &selected,
            environment.clone(),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    Runner::new(adapter.clone(), Some(state.clone()))
        .apply(
            &first,
            &plan,
            &RunOptions {
                environment: environment.clone(),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let second = build("select 1 as id, 'x' as extra");
    let plan = Planner::new(adapter.clone(), Some(state.clone()))
        .plan(&second, &selected, environment, &PlanOptions::default())
        .await
        .unwrap();
    let results = plan
        .models
        .iter()
        .find(|model| model.id == "assay.results")
        .unwrap();
    assert_eq!(results.action, PlanAction::Build);
    let reason = results
        .reasons
        .iter()
        .find(|reason| reason.kind == ReasonKind::DependencyChange)
        .expect("a dependency-change reason");
    assert!(reason.detail.contains("assay.raw"), "{}", reason.detail);
    assert_eq!(reason.subject.as_deref(), Some("assay.raw"));
}

// ---------------------------------------------------------------------
// Execution resilience: retries, fail-fast, timeouts, resume, retry.
// ---------------------------------------------------------------------

/// A retry policy with millisecond-scale backoff for tests.
fn retrying(retries: u32) -> RunOptions {
    RunOptions {
        retry: RetryPolicy {
            retries,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(10),
        },
        ..Default::default()
    }
}

fn model_result<'a>(result: &'a RunResult, name: &str) -> &'a ModelResult {
    result
        .models
        .iter()
        .find(|model| model.model == name)
        .unwrap_or_else(|| panic!("no model result for {name}"))
}

#[tokio::test]
async fn transient_adapter_failure_retries_then_succeeds() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_first(
        "assay.raw",
        1,
        AdapterError::new("TRINO_TRANSPORT", "temporary network failure").retryable(),
    );
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &retrying(2))
        .await
        .unwrap();

    let raw = model_result(&result, "assay.raw");
    assert_eq!(raw.status, ExecutionStatus::Passed);
    assert_eq!(raw.attempts.len(), 2, "{:?}", raw.attempts);
    assert_eq!(raw.attempts[0].attempt, 1);
    assert!(raw.attempts[0].failure.is_some());
    assert_eq!(adapter.attempts("assay.raw"), 2);
    assert!(result.events.iter().any(|event| matches!(
        event,
        EngineEvent::ModelRetrying { model, attempt: 1, .. } if model == "assay.raw"
    )));
    assert_eq!(result.status, ExecutionStatus::Passed);
}

#[tokio::test]
async fn sql_errors_fail_once_and_are_not_retried() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with(
        "assay.results",
        AdapterError::new("COLUMN_NOT_FOUND", "column `titre` does not exist"),
    );
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &retrying(5))
        .await
        .unwrap();

    let failed = model_result(&result, "assay.results");
    assert_eq!(failed.status, ExecutionStatus::Failed);
    assert_eq!(adapter.attempts("assay.results"), 1);
    assert_eq!(failed.attempts.len(), 1);
    let failure = failed.failure.as_ref().expect("structured failure");
    assert_eq!(failure.category, FailureCategory::Sql);
    assert_eq!(failure.adapter_code.as_deref(), Some("COLUMN_NOT_FOUND"));
    assert!(!failure.retryable);
    assert_eq!(
        model_result(&result, "reporting.monthly").status,
        ExecutionStatus::Blocked
    );
    assert_eq!(result.status, ExecutionStatus::Failed);
}

#[tokio::test]
async fn retry_exhaustion_records_every_attempt() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with(
        "assay.raw",
        AdapterError::new("TRINO_TRANSPORT", "warehouse unreachable").retryable(),
    );
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &retrying(2))
        .await
        .unwrap();

    let raw = model_result(&result, "assay.raw");
    assert_eq!(raw.status, ExecutionStatus::Failed);
    assert_eq!(adapter.attempts("assay.raw"), 3);
    assert_eq!(raw.attempts.len(), 3);
    assert_eq!(
        raw.attempts
            .iter()
            .map(|attempt| attempt.attempt)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert!(raw.attempts.iter().all(|attempt| attempt.failure.is_some()));
    let failure = raw.failure.as_ref().unwrap();
    assert_eq!(failure.category, FailureCategory::Adapter);
    assert_eq!(failure.attempt, 3);
}

#[tokio::test]
async fn fail_fast_stops_scheduling_and_cancels_inflight() {
    let compilation = compile(&SemanticProject::in_memory(vec![
        model("main.a", "select * from external.a"),
        model("main.b", "select * from external.b"),
        model("main.c", "select * from main.b"),
        model("main.d", "select * from main.a"),
    ]));
    assert!(compilation.is_ok());
    let adapter = Arc::new(FakeAdapter::default());
    adapter.fail_with("main.a", AdapterError::new("FAKE001", "boom"));
    adapter.slow_target("main.b", 500);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                concurrency: 2,
                run_tests: false,
                fail_fast: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(
        model_result(&result, "main.a").status,
        ExecutionStatus::Failed
    );
    // `d` can never run — it is blocked, not just unscheduled.
    assert_eq!(
        model_result(&result, "main.d").status,
        ExecutionStatus::Blocked
    );
    // `b` was in flight when the failure landed and `c` never started: both
    // are cancelled under fail-fast.
    assert_eq!(
        model_result(&result, "main.b").status,
        ExecutionStatus::Cancelled
    );
    assert_eq!(
        model_result(&result, "main.c").status,
        ExecutionStatus::Cancelled
    );
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert_eq!(result.counts.failed, 1);
    assert_eq!(result.counts.blocked, 1);
    assert_eq!(result.counts.cancelled, 2);
}

#[tokio::test]
async fn model_timeout_is_classified_distinctly() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.slow_target("assay.raw", 10_000);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                run_tests: false,
                model_timeout: Some(Duration::from_millis(50)),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let raw = model_result(&result, "assay.raw");
    assert_eq!(raw.status, ExecutionStatus::Failed);
    let failure = raw.failure.as_ref().unwrap();
    assert_eq!(failure.category, FailureCategory::Timeout);
    assert_eq!(failure.attempt, 1);
    // The timeout blocks dependents but the independent branch still ran.
    assert_eq!(
        model_result(&result, "assay.results").status,
        ExecutionStatus::Blocked
    );
    assert_eq!(
        model_result(&result, "analytics.d").status,
        ExecutionStatus::Passed
    );
    assert_eq!(result.status, ExecutionStatus::Failed);
}

#[tokio::test]
async fn run_progress_is_persisted_incrementally() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with("assay.results", AdapterError::new("FAKE001", "boom"));
    let plan = plan_all(&compilation, adapter.clone()).await;

    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();

    // The run record carries its manifest and final status.
    let stored = state.run(&result.run_id).unwrap().expect("run persisted");
    assert_eq!(stored.record.status, ExecutionStatus::Failed);
    assert!(stored.record.finished_at.is_some());
    assert!(stored.plan.is_some(), "plan manifest persisted for resume");
    assert_eq!(stored.record.failed_count, 1);

    // Per-model progress: every node has a record with the right status and
    // failure classification.
    let records = state.model_runs(&result.run_id).unwrap();
    let status_of = |name: &str| {
        records
            .iter()
            .find(|record| record.model_id == name)
            .map(|record| record.status)
    };
    assert_eq!(status_of("assay.raw"), Some(ExecutionStatus::Passed));
    assert_eq!(status_of("assay.results"), Some(ExecutionStatus::Failed));
    assert_eq!(
        status_of("reporting.monthly"),
        Some(ExecutionStatus::Blocked)
    );
    let failed = records
        .iter()
        .find(|record| record.model_id == "assay.results")
        .unwrap();
    assert_eq!(failed.error_category.as_deref(), Some("adapter"));
    assert_eq!(failed.attempts.len(), 1);
    assert!(!failed.desired_version.is_empty());

    // Only genuinely built models are recorded as materialised.
    assert!(state
        .materialized_version("assay.results", None)
        .unwrap()
        .is_none());
    assert!(state
        .materialized_version("assay.raw", None)
        .unwrap()
        .is_some());

    // Prefix lookup resolves the run for resume/retry commands.
    let found = state.find_runs(&result.run_id[..8]).unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].run_id, result.run_id);
}

#[tokio::test]
async fn resume_reuses_passed_work_and_reruns_the_rest() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with("assay.results", AdapterError::new("FAKE001", "boom"));
    adapter.slow_target("analytics.e", 1500);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let plan = plan_all(&compilation, adapter.clone()).await;

    // Kill the run mid-flight: `assay.results` has already failed (blocking
    // `reporting.monthly`); `analytics.e` on the independent branch was
    // still building — its record stays `running`.
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &compilation,
        &plan,
        RunOptions::default(),
        Duration::from_millis(250),
    )
    .await;
    let created_before = adapter.created.lock().unwrap().len();

    adapter.heal("assay.results");
    let resumed = runner
        .resume(&compilation, &run_id[..8], &RunOptions::default())
        .await
        .unwrap();

    // Same run id — the run was continued, not replaced.
    assert_eq!(resumed.run_id, run_id);
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&resumed, "assay.raw").status,
        ExecutionStatus::Cached
    );
    assert_eq!(
        model_result(&resumed, "analytics.d").status,
        ExecutionStatus::Cached
    );
    assert_eq!(
        model_result(&resumed, "assay.results").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        model_result(&resumed, "reporting.monthly").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        model_result(&resumed, "analytics.e").status,
        ExecutionStatus::Passed
    );
    // Only the failed/interrupted work re-executed against the adapter.
    let created = adapter.created.lock().unwrap().clone();
    let mut new_creates: Vec<&String> = created[created_before..].iter().collect();
    new_creates.sort();
    assert_eq!(
        new_creates,
        vec!["analytics.e", "assay.results", "reporting.monthly"]
    );

    // The model record accumulated attempts across invocations.
    let records = state.model_runs(&resumed.run_id).unwrap();
    let results = records
        .iter()
        .find(|record| record.model_id == "assay.results")
        .unwrap();
    assert_eq!(results.status, ExecutionStatus::Passed);
    assert_eq!(results.attempts.len(), 2, "{:?}", results.attempts);
    assert_eq!(results.attempts[1].attempt, 2);

    // Still exactly one run in history.
    assert_eq!(state.runs().unwrap().len(), 1);
}

#[tokio::test]
async fn resume_does_not_trust_stale_success_when_versions_changed() {
    // run1: `main.a` passes; the process dies while `main.b` builds.
    let build = |a_sql: &str| {
        let compilation = compile(&SemanticProject::in_memory(vec![
            model("main.a", a_sql),
            model("main.b", "select * from main.a"),
        ]));
        assert!(compilation.is_ok());
        compilation
    };
    let compilation = build("select 1 as id from external.a");
    let adapter = Arc::new(FakeAdapter::default());
    adapter.slow_target("main.b", 1500);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let plan = plan_all(&compilation, adapter.clone()).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &compilation,
        &plan,
        RunOptions::default(),
        Duration::from_millis(250),
    )
    .await;

    // `main.a` changed since the run — its earlier success is stale and
    // must not be reused.
    let changed = build("select 1 as id, 'x' as extra from external.a");
    let resumed = runner
        .resume(&changed, &run_id[..8], &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&resumed, "main.a").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        adapter.attempts("main.a"),
        2,
        "stale success must not be reused"
    );
}

#[tokio::test]
async fn resume_refuses_an_incompatible_workspace() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.slow_target("reporting.monthly", 1500);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let plan = plan_all(&compilation, adapter.clone()).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &compilation,
        &plan,
        RunOptions::default(),
        Duration::from_millis(250),
    )
    .await;

    // A model the run executed no longer exists — refuse rather than guess.
    let shrunk = compile(&SemanticProject::in_memory(vec![
        model("assay.raw", "select * from external.raw_assay_results"),
        model("assay.results", "select * from assay.raw"),
    ]));
    let error = runner
        .resume(&shrunk, &run_id[..8], &RunOptions::default())
        .await
        .expect_err("incompatible resume refused");
    assert!(error.to_string().contains("no longer exists"), "{error}");
}

#[tokio::test]
async fn resume_redirects_a_finished_failed_run_to_retry_failed() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with("assay.results", AdapterError::new("FAKE001", "boom"));
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let first = runner
        .apply(
            &compilation,
            &plan_all(&compilation, adapter.clone()).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.status, ExecutionStatus::Failed);

    // A finished run's history is immutable: resume refuses and points at
    // --retry-failed instead of rewriting it.
    let error = runner
        .resume(&compilation, &first.run_id[..8], &RunOptions::default())
        .await
        .expect_err("a finished run is not resumable");
    assert!(error.to_string().contains("--retry-failed"), "{error}");
}

#[tokio::test]
async fn retry_failed_reruns_only_the_failed_portion() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    adapter.fail_with("assay.results", AdapterError::new("FAKE001", "boom"));
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));

    let first = runner
        .apply(
            &compilation,
            &plan_all(&compilation, adapter.clone()).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.status, ExecutionStatus::Failed);

    adapter.heal("assay.results");
    let retry = runner
        .retry_failed(&compilation, &first.run_id[..8], &RunOptions::default())
        .await
        .unwrap();

    // A new run continuing the old one.
    assert_ne!(retry.run_id, first.run_id);
    assert_eq!(retry.continued_from.as_deref(), Some(first.run_id.as_str()));
    // The failed/blocked models rerun and pass; `assay.raw` is pulled in as
    // a dependency of `assay.results` but already materialised, so it is
    // skipped without touching the adapter.
    let failed = model_result(&retry, "assay.results");
    assert_eq!(failed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&retry, "reporting.monthly").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        model_result(&retry, "assay.raw").status,
        ExecutionStatus::Skipped
    );
    assert_eq!(
        adapter.attempts("assay.raw"),
        1,
        "the passed upstream must not rebuild"
    );
    // The healthy independent branch is not part of the retry at all.
    assert!(!retry
        .models
        .iter()
        .any(|model| model.model.starts_with("analytics.")));
    assert_eq!(retry.status, ExecutionStatus::Passed);
    assert_eq!(state.runs().unwrap().len(), 2);

    // A second retry of the same run finds the failed portion already
    // materialised — it refuses rather than producing an all-skip no-op.
    let error = runner
        .retry_failed(&compilation, &first.run_id[..8], &RunOptions::default())
        .await
        .expect_err("nothing left to retry");
    assert!(error.to_string().contains("nothing to retry"), "{error}");
}

/// `Cached` is executable work: when the failed model can now adopt a
/// verified sibling environment's output, the retry must run the adoption —
/// not report the portion "already materialised" and skip it. Tests over
/// the adopted model stay in scope: what the environment holds changed.
#[tokio::test]
async fn retry_failed_executes_a_now_cacheable_model() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));

    // `assay.results` fails under prod; `reporting.monthly` is blocked by it.
    adapter.fail_with("assay.results", AdapterError::new("FAKE001", "boom"));
    let first = runner
        .apply(
            &compilation,
            &plan_all_with_state(
                &compilation,
                adapter.clone(),
                state.clone(),
                Some("prod".to_string()),
            )
            .await,
            &RunOptions {
                environment: Some("prod".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first.status, ExecutionStatus::Failed);

    // The same content materialises under dev — its records are reuse
    // evidence for the retry.
    adapter.heal("assay.results");
    for model in &compilation.models {
        adapter.set_output_identity(&model.target.display(), "snap:dev");
    }
    runner
        .apply(
            &compilation,
            &plan_all_with_state(
                &compilation,
                adapter.clone(),
                state.clone(),
                Some("dev".to_string()),
            )
            .await,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dev_run = state
        .materialized_version("assay.results", Some("dev"))
        .unwrap()
        .expect("dev record")
        .run_id;

    let retry = runner
        .retry_failed(
            &compilation,
            &first.run_id[..8],
            &RunOptions {
                environment: Some("prod".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("a cacheable failed model is retryable work");

    // The failed and blocked models adopt — no SQL ran for them.
    assert_eq!(
        model_result(&retry, "assay.results").status,
        ExecutionStatus::Cached
    );
    assert_eq!(
        model_result(&retry, "reporting.monthly").status,
        ExecutionStatus::Cached
    );
    assert_eq!(
        adapter.attempts("assay.results"),
        2,
        "the failed prod attempt and the dev build — the retry rebuilt nothing"
    );

    // The environment received its own record, carrying the producing run.
    let record = state
        .materialized_version("assay.results", Some("prod"))
        .unwrap()
        .expect("prod adopts a record");
    assert_eq!(record.run_id, dev_run);

    // The test over the adopted model ran; the unrelated test did not.
    assert!(retry
        .tests
        .iter()
        .any(|test| test.test == "results_positive" && test.status == ExecutionStatus::Passed));
    assert!(!retry.tests.iter().any(|test| test.test == "raw_not_null"));
    assert_eq!(retry.status, ExecutionStatus::Passed);
}

#[tokio::test]
async fn a_run_binds_its_post_execution_reference_hash() {
    // The run row starts unbound; the orchestration layer records the
    // environment's post-run head once execution and tests have passed.
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                environment: Some("ci/x".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.status, ExecutionStatus::Passed);

    let before = state
        .latest_run(Some("ci/x"))
        .unwrap()
        .expect("run recorded");
    assert_eq!(before.reference_hash, None);

    state
        .bind_run_reference_hash(&result.run_id, "post-run-head")
        .unwrap();
    let bound = state
        .latest_run(Some("ci/x"))
        .unwrap()
        .expect("run recorded");
    assert_eq!(bound.reference_hash.as_deref(), Some("post-run-head"));
    // `run()` reads the same column.
    assert_eq!(
        state
            .run(&result.run_id)
            .unwrap()
            .expect("run")
            .record
            .reference_hash
            .as_deref(),
        Some("post-run-head")
    );
}

#[tokio::test]
async fn retry_failed_refuses_an_unfinished_run() {
    // Simulate a killed process: a run row that never finished.
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = project_with_tests();
    let plan = plan_all(&compilation, Arc::new(FakeAdapter::default())).await;
    state
        .start_run(
            &phlo_transform_engine::RunRecord {
                run_id: "deadbeef-0000-0000-0000-000000000000".to_string(),
                plan_id: plan.id.clone(),
                environment: None,
                started_at: "2026-01-01T00:00:00Z".to_string(),
                finished_at: None,
                status: ExecutionStatus::Running,
                model_count: plan.models.len(),
                failed_count: 0,
                reference_hash: None,
            },
            &phlo_transform_engine::StoredPlan {
                options: Default::default(),
                plan_id: plan.id.clone(),
                environment: None,
                models: Vec::new(),
                seeds: Vec::new(),
                tests: Vec::new(),
            },
        )
        .unwrap();

    let adapter = Arc::new(FakeAdapter::default());
    let runner = Runner::new(adapter, Some(state));
    let error = runner
        .retry_failed(&compilation, "deadbeef", &RunOptions::default())
        .await
        .expect_err("unfinished runs must be resumed, not retried");
    assert!(error.to_string().contains("--resume"), "{error}");
}

#[tokio::test]
async fn cancelled_run_can_be_resumed() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::with_delay(60));
    adapter.set_test_rows(0);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));

    let cancel = CancelHandle::default();
    let signal = cancel.clone();
    let options = RunOptions {
        concurrency: 1,
        cancel,
        ..Default::default()
    };
    let first = {
        let runner = Runner::new(adapter.clone(), Some(state.clone()));
        let compilation = compilation.clone();
        let plan = plan.clone();
        let handle = tokio::spawn(async move { runner.apply(&compilation, &plan, &options).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        signal.cancel();
        handle.await.unwrap().unwrap()
    };
    assert_eq!(first.status, ExecutionStatus::Cancelled);

    // Resume the cancelled run: cancelled/not-started work runs now.
    let resumed = runner
        .resume(&compilation, &first.run_id[..8], &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert!(resumed
        .models
        .iter()
        .all(|model| model.status.is_satisfied()));
}

#[tokio::test]
async fn a_failed_test_fails_the_run_not_the_model() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(3);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();

    assert_eq!(result.status, ExecutionStatus::Failed);
    // The model execution itself passed — only the assertion failed.
    assert!(result
        .models
        .iter()
        .all(|model| model.status == ExecutionStatus::Passed));
    assert!(result
        .tests
        .iter()
        .all(|test| test.status == ExecutionStatus::Failed));
    let failure = result.tests[0].failure.as_ref().unwrap();
    assert_eq!(failure.category, FailureCategory::Test);
    // And the materialisation was recorded — the table really was built.
    assert!(state
        .materialized_version("assay.results", None)
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn seed_loads_retry_under_the_same_policy() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();
    let mut project =
        SemanticProject::in_memory(vec![model("main.events", "select * from raw.raw_events")]);
    project.workspace_root = Some(dir.path().to_path_buf());
    project.seeds = vec![SemanticSeed {
        name: "raw_events".to_string(),
        path: PathBuf::from("seeds/raw_events.csv"),
        schema: Some("raw".to_string()),
        content_hash: "hash-v1".to_string(),
        columns: vec!["id".to_string(), "status".to_string()],
    }];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    adapter.fail_first(
        "raw.raw_events",
        1,
        AdapterError::new("TRINO_TRANSPORT", "transient").retryable(),
    );
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &retrying(1))
        .await
        .unwrap();

    assert_eq!(result.seeds.len(), 1);
    assert_eq!(result.seeds[0].status, ExecutionStatus::Passed);
    assert_eq!(result.seeds[0].attempts.len(), 2);
    assert!(result.events.iter().any(|event| matches!(
        event,
        EngineEvent::SeedRetrying { seed, attempt: 1, .. } if seed == "raw_events"
    )));
    assert_eq!(result.status, ExecutionStatus::Passed);
}

#[tokio::test]
async fn seed_failure_blocks_consumers_and_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();
    let mut project = SemanticProject::in_memory(vec![
        model("main.events", "select * from raw.raw_events"),
        model("main.other", "select * from external.other"),
    ]);
    project.workspace_root = Some(dir.path().to_path_buf());
    project.seeds = vec![SemanticSeed {
        name: "raw_events".to_string(),
        path: PathBuf::from("seeds/raw_events.csv"),
        schema: Some("raw".to_string()),
        content_hash: "hash-v1".to_string(),
        columns: vec!["id".to_string(), "status".to_string()],
    }];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    adapter
        .fail_loads
        .lock()
        .unwrap()
        .insert("raw.raw_events".to_string());
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();

    assert_eq!(result.seeds[0].status, ExecutionStatus::Failed);
    // The consumer is blocked — it never read a missing seed table.
    assert_eq!(
        model_result(&result, "main.events").status,
        ExecutionStatus::Blocked
    );
    assert_eq!(
        model_result(&result, "main.events")
            .failure
            .as_ref()
            .unwrap()
            .category,
        FailureCategory::Dependency
    );
    // The independent model still ran.
    assert_eq!(
        model_result(&result, "main.other").status,
        ExecutionStatus::Passed
    );
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert!(adapter
        .created
        .lock()
        .unwrap()
        .iter()
        .all(|target| target != "main.events"));
}

#[tokio::test]
async fn results_follow_plan_order_not_completion_order() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    // Give an early model a longer delay so completion order would differ
    // from plan order if results were unordered.
    adapter.slow_target("analytics.d", 50);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                concurrency: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result_order: Vec<&str> = result
        .models
        .iter()
        .map(|model| model.model.as_str())
        .collect();
    let plan_order: Vec<&str> = plan.models.iter().map(|model| model.id.as_str()).collect();
    assert_eq!(result_order, plan_order);
}

#[tokio::test]
async fn resume_replans_a_model_skipped_in_the_interrupted_run() {
    // run 1 builds and passes; run 2 is killed while the changed `main.b`
    // builds, leaving `main.a` recorded as skipped.
    let build = |a_sql: &str, b_sql: &str| {
        let compilation = compile(&SemanticProject::in_memory(vec![
            model("main.a", a_sql),
            model("main.b", b_sql),
        ]));
        assert!(compilation.is_ok());
        compilation
    };
    let v1 = build(
        "select 1 as id from external.a",
        "select 2 as id from external.b",
    );
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    runner
        .apply(
            &v1,
            &plan_all(&v1, adapter.clone()).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(adapter.attempts("main.a"), 1);

    // run 2: `main.a` unchanged → skipped; `main.b` rebuilds slowly and the
    // process dies mid-build.
    let v2 = build(
        "select 1 as id from external.a",
        "select 2 as id, 'x' as extra from external.b",
    );
    adapter.slow_target("main.b", 1500);
    let plan2 = plan_all_with_state(&v2, adapter.clone(), state.clone(), None).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        RunOptions::default(),
        Duration::from_millis(250),
    )
    .await;
    let record = state
        .model_runs(&run_id)
        .unwrap()
        .into_iter()
        .find(|record| record.model_id == "main.a")
        .unwrap();
    assert_eq!(record.status, ExecutionStatus::Skipped);

    // `main.a` then changes — resuming must not keep its stale skip.
    let v3 = build(
        "select 7 as id from external.a",
        "select 2 as id, 'x' as extra from external.b",
    );
    let resumed = runner
        .resume(&v3, &run_id[..8], &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&resumed, "main.a").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        adapter.attempts("main.a"),
        2,
        "a stale skip must become a build when the version moved"
    );
}

#[tokio::test]
async fn resume_replans_a_model_cached_in_the_interrupted_run() {
    // `dev` materialises both models; the `prod` run is killed mid-`main.b`
    // (changed for prod so it builds) leaving `main.a` cached from `dev`'s
    // identical version.
    let build = |a_sql: &str, b_sql: &str| {
        let compilation = compile(&SemanticProject::in_memory(vec![
            model("main.a", a_sql),
            model("main.b", b_sql),
        ]));
        assert!(compilation.is_ok());
        compilation
    };
    let v1 = build(
        "select 1 as id from external.a",
        "select 2 as id from external.b",
    );
    let adapter = Arc::new(FakeAdapter::default());
    for model in &v1.models {
        adapter.set_output_identity(&model.target.display(), "snap:1");
    }
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let dev = RunOptions {
        environment: Some("dev".to_string()),
        ..Default::default()
    };
    runner
        .apply(&v1, &plan_all(&v1, adapter.clone()).await, &dev)
        .await
        .unwrap();
    assert_eq!(adapter.attempts("main.a"), 1);

    // `main.b` differs from the dev build so the prod run has real work to
    // interrupt; `main.a` is unchanged so prod plans it as a cross-env
    // cache hit.
    let v2 = build(
        "select 1 as id from external.a",
        "select 3 as id from external.b",
    );
    let prod = RunOptions {
        environment: Some("prod".to_string()),
        ..Default::default()
    };
    adapter.slow_target("main.b", 1500);
    let plan2 = plan_all_with_state(
        &v2,
        adapter.clone(),
        state.clone(),
        Some("prod".to_string()),
    )
    .await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        prod.clone(),
        Duration::from_millis(250),
    )
    .await;
    let record = state
        .model_runs(&run_id)
        .unwrap()
        .into_iter()
        .find(|record| record.model_id == "main.a")
        .unwrap();
    assert_eq!(record.status, ExecutionStatus::Cached);

    // `main.a` then changes: the new version was never materialised
    // anywhere — resume must build it rather than keep the stale cache.
    let v3 = build(
        "select 9 as id from external.a",
        "select 3 as id from external.b",
    );
    let resumed = runner.resume(&v3, &run_id[..8], &prod).await.unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        adapter.attempts("main.a"),
        2,
        "a stale cache hit must become a build when the version moved"
    );
}

#[tokio::test]
async fn resume_reloads_a_seed_skipped_in_the_interrupted_run() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("seeds")).unwrap();
    std::fs::write(
        dir.path().join("seeds/raw_events.csv"),
        "id,status\n1,placed\n",
    )
    .unwrap();
    let build = |hash: &str, slow_sql: &str| {
        let mut project = SemanticProject::in_memory(vec![
            model("main.events", "select * from raw.raw_events"),
            model("main.slow", slow_sql),
        ]);
        project.workspace_root = Some(dir.path().to_path_buf());
        project.seeds = vec![SemanticSeed {
            name: "raw_events".to_string(),
            path: PathBuf::from("seeds/raw_events.csv"),
            schema: Some("raw".to_string()),
            content_hash: hash.to_string(),
            columns: vec!["id".to_string(), "status".to_string()],
        }];
        let compilation = compile(&project);
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));

    // run 1: seed loads, models build.
    let v1 = build("hash-v1", "select 1 as id from external.slow");
    runner
        .apply(
            &v1,
            &plan_all(&v1, adapter.clone()).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(adapter.loaded_csvs.lock().unwrap().len(), 1);

    // run 2 (interrupted): seed unchanged → skipped; `main.slow` changed so
    // it rebuilds — the process dies mid-build.
    let v2 = build("hash-v1", "select 2 as id from external.slow");
    adapter.slow_target("main.slow", 1500);
    let plan2 = plan_all_with_state(&v2, adapter.clone(), state.clone(), None).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        RunOptions::default(),
        Duration::from_millis(250),
    )
    .await;
    let record = state
        .seed_runs(&run_id)
        .unwrap()
        .into_iter()
        .find(|record| record.name == "raw_events")
        .unwrap();
    assert_eq!(record.status, ExecutionStatus::Skipped);

    // The CSV then changed — resume must reload, not keep the stale skip.
    let v3 = build("hash-v2", "select 2 as id from external.slow");
    let resumed = runner
        .resume(&v3, &run_id[..8], &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(resumed.seeds[0].status, ExecutionStatus::Passed);
    assert_eq!(
        adapter.loaded_csvs.lock().unwrap().len(),
        2,
        "a changed seed must reload even though it was skipped in the run"
    );
}

#[tokio::test]
async fn retry_failed_reruns_a_failed_test() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    // Every test query returns rows — both tests fail while all models pass.
    adapter.set_test_rows(3);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let first = runner
        .apply(
            &compilation,
            &plan_all(&compilation, adapter.clone()).await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(first.status, ExecutionStatus::Failed);
    assert!(first
        .tests
        .iter()
        .all(|test| test.status == ExecutionStatus::Failed));

    adapter.set_test_rows(0);
    let retry = runner
        .retry_failed(&compilation, &first.run_id[..8], &RunOptions::default())
        .await
        .expect("test-only failures are retryable work");

    assert_ne!(retry.run_id, first.run_id);
    assert_eq!(retry.continued_from.as_deref(), Some(first.run_id.as_str()));
    assert!(retry
        .tests
        .iter()
        .all(|test| test.status == ExecutionStatus::Passed));
    // No model needed rebuilding — the failed tests rerun against the
    // already-materialised datasets.
    assert!(retry.models.iter().all(|model| model.status.is_satisfied()));
    assert_eq!(adapter.attempts("assay.raw"), 1, "nothing rebuilt");
    assert_eq!(retry.status, ExecutionStatus::Passed);
    assert_eq!(state.runs().unwrap().len(), 2);
}

#[tokio::test]
async fn a_killed_run_keeps_the_attempts_it_already_made() {
    // `main.flaky` fails once with a retryable error; a huge backoff parks
    // the run mid-retry — killing it there must still show the attempt.
    let compilation = compile(&SemanticProject::in_memory(vec![model(
        "main.flaky",
        "select 1 as id from external.a",
    )]));
    assert!(compilation.is_ok());
    let adapter = Arc::new(FakeAdapter::default());
    adapter.fail_first(
        "main.flaky",
        1,
        AdapterError::new("TRINO_TRANSPORT", "connection reset").retryable(),
    );
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let plan = plan_all(&compilation, adapter.clone()).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &compilation,
        &plan,
        RunOptions {
            retry: RetryPolicy {
                retries: 3,
                base_delay: Duration::from_secs(60),
                max_delay: Duration::from_secs(60),
            },
            ..Default::default()
        },
        Duration::from_millis(250),
    )
    .await;

    let records = state.model_runs(&run_id).unwrap();
    let record = records
        .iter()
        .find(|record| record.model_id == "main.flaky")
        .unwrap();
    assert_eq!(record.status, ExecutionStatus::Running);
    assert_eq!(
        record.attempts.len(),
        1,
        "the failed attempt must be persisted before backoff, not lost"
    );
    assert!(record.attempts[0]
        .failure
        .as_ref()
        .is_some_and(|failure| failure.retryable));

    // And resume continues the attempt numbering rather than restarting.
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let resumed = runner
        .resume(&compilation, &run_id[..8], &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    let record = state
        .model_runs(&run_id)
        .unwrap()
        .into_iter()
        .find(|record| record.model_id == "main.flaky")
        .unwrap();
    assert_eq!(record.attempts.len(), 2, "{:?}", record.attempts);
    assert_eq!(record.attempts[1].attempt, 2);
}

#[tokio::test]
async fn timeout_cancels_the_in_flight_query() {
    let compilation = compile(&SemanticProject::in_memory(vec![model(
        "main.slow",
        "select 1 as id from external.a",
    )]));
    assert!(compilation.is_ok());
    let adapter = Arc::new(FakeAdapter::default());
    adapter.slow_target("main.slow", 5000);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                model_timeout: Some(Duration::from_millis(100)),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let model = model_result(&result, "main.slow");
    assert_eq!(model.status, ExecutionStatus::Failed);
    assert_eq!(
        model.failure.as_ref().unwrap().category,
        FailureCategory::Timeout
    );
    assert!(
        adapter
            .cancelled_queries()
            .iter()
            .any(|query| query.ends_with(":main.slow")),
        "the in-flight warehouse query must be cancelled, not just dropped"
    );
}

#[tokio::test]
async fn fail_fast_cancels_in_flight_queries() {
    // `main.a` fails shortly after `main.b` starts building — fail-fast
    // aborts b's task *and* cancels its warehouse query.
    let compilation = compile(&SemanticProject::in_memory(vec![
        model("main.a", "select 1 as id from external.a"),
        model("main.b", "select 2 as id from external.b"),
    ]));
    assert!(compilation.is_ok());
    let adapter = Arc::new(FakeAdapter::default());
    adapter.fail_with("main.a", AdapterError::new("FAKE001", "boom"));
    adapter.slow_target("main.a", 100);
    adapter.slow_target("main.b", 5000);
    let plan = plan_all(&compilation, adapter.clone()).await;
    let runner = Runner::new(adapter.clone(), None);
    let result = runner
        .apply(
            &compilation,
            &plan,
            &RunOptions {
                concurrency: 2,
                fail_fast: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(
        model_result(&result, "main.a").status,
        ExecutionStatus::Failed
    );
    assert_eq!(
        model_result(&result, "main.b").status,
        ExecutionStatus::Cancelled
    );
    assert!(
        adapter
            .cancelled_queries()
            .iter()
            .any(|query| query.ends_with(":main.b")),
        "fail-fast must cancel in-flight warehouse queries"
    );
}

/// A store that accepts everything except the simulated failure points:
/// `record_model` always fails. Without `evidence_read_only` the evidence
/// surface rejects outright, like a store that never learned the evidence
/// table; with it, evidence reads reach the inner store while the
/// evidence writes refuse — a store that reads successfully yet cannot
/// persist.
struct FailingStore {
    inner: SqliteStateStore,
    evidence_read_only: bool,
}

impl FailingStore {
    fn new(inner: SqliteStateStore) -> Self {
        Self {
            inner,
            evidence_read_only: false,
        }
    }

    fn read_only_evidence(inner: SqliteStateStore) -> Self {
        Self {
            inner,
            evidence_read_only: true,
        }
    }

    fn evidence_unsupported<T>() -> Result<T, EngineError> {
        Err(EngineError::State(
            "this state store does not persist audit evidence".to_string(),
        ))
    }
}

impl StateStore for FailingStore {
    fn start_run(&self, run: &RunRecord, plan: &StoredPlan) -> Result<(), EngineError> {
        self.inner.start_run(run, plan)
    }

    fn reopen_run(&self, run_id: &str) -> Result<(), EngineError> {
        self.inner.reopen_run(run_id)
    }

    fn bind_run_reference_hash(
        &self,
        run_id: &str,
        reference_hash: &str,
    ) -> Result<(), EngineError> {
        self.inner.bind_run_reference_hash(run_id, reference_hash)
    }

    fn finish_run(
        &self,
        run_id: &str,
        status: ExecutionStatus,
        finished_at: &str,
        failed_count: usize,
    ) -> Result<(), EngineError> {
        self.inner
            .finish_run(run_id, status, finished_at, failed_count)
    }

    fn record_model(&self, _record: &ModelRunRecord) -> Result<(), EngineError> {
        Err(EngineError::State("simulated write failure".to_string()))
    }

    fn record_seed_run(&self, record: &SeedRunRecord) -> Result<(), EngineError> {
        self.inner.record_seed_run(record)
    }

    fn record_test(&self, record: &TestRunRecord) -> Result<(), EngineError> {
        self.inner.record_test(record)
    }

    fn runs(&self) -> Result<Vec<RunSummary>, EngineError> {
        self.inner.runs()
    }

    fn latest_run(&self, environment: Option<&str>) -> Result<Option<RunSummary>, EngineError> {
        self.inner.latest_run(environment)
    }

    fn run(&self, run_id: &str) -> Result<Option<StoredRun>, EngineError> {
        self.inner.run(run_id)
    }

    fn find_runs(&self, prefix: &str) -> Result<Vec<RunSummary>, EngineError> {
        self.inner.find_runs(prefix)
    }

    fn model_runs(&self, run_id: &str) -> Result<Vec<ModelRunRecord>, EngineError> {
        self.inner.model_runs(run_id)
    }

    fn seed_runs(&self, run_id: &str) -> Result<Vec<SeedRunRecord>, EngineError> {
        self.inner.seed_runs(run_id)
    }

    fn test_runs(&self, run_id: &str) -> Result<Vec<TestRunRecord>, EngineError> {
        self.inner.test_runs(run_id)
    }

    fn record_materialized(&self, record: &MaterializedRecord) -> Result<(), EngineError> {
        self.inner.record_materialized(record)
    }

    fn materialized_version(
        &self,
        model_id: &str,
        environment: Option<&str>,
    ) -> Result<Option<MaterializedRecord>, EngineError> {
        self.inner.materialized_version(model_id, environment)
    }

    fn materialized_by_hash(
        &self,
        version_hash: &str,
    ) -> Result<Vec<MaterializedRecord>, EngineError> {
        self.inner.materialized_by_hash(version_hash)
    }

    fn materialized_in(
        &self,
        environment: Option<&str>,
    ) -> Result<Vec<MaterializedRecord>, EngineError> {
        self.inner.materialized_in(environment)
    }

    fn record_promotion(
        &self,
        record: &phlo_transform_engine::PromotionRecord,
    ) -> Result<(), EngineError> {
        self.inner.record_promotion(record)
    }

    fn promotions(&self) -> Result<Vec<phlo_transform_engine::PromotionRecord>, EngineError> {
        self.inner.promotions()
    }

    fn set_watermark(
        &self,
        model_id: &str,
        environment: Option<&str>,
        value: &str,
        run_id: &str,
    ) -> Result<(), EngineError> {
        self.inner
            .set_watermark(model_id, environment, value, run_id)
    }

    fn watermark(
        &self,
        model_id: &str,
        environment: Option<&str>,
    ) -> Result<Option<String>, EngineError> {
        self.inner.watermark(model_id, environment)
    }

    fn record_seed(&self, record: &SeedRecord) -> Result<(), EngineError> {
        self.inner.record_seed(record)
    }

    fn seed_state(
        &self,
        name: &str,
        environment: Option<&str>,
    ) -> Result<Option<SeedRecord>, EngineError> {
        self.inner.seed_state(name, environment)
    }

    fn seeds_in(&self, environment: Option<&str>) -> Result<Vec<SeedRecord>, EngineError> {
        self.inner.seeds_in(environment)
    }

    fn record_evidence(&self, _record: &EvidenceRecord) -> Result<(), EngineError> {
        if self.evidence_read_only {
            return Err(EngineError::State(
                "simulated evidence write refusal".to_string(),
            ));
        }
        Self::evidence_unsupported()
    }

    fn evidence_for(
        &self,
        kind: EvidenceKind,
        subject: &str,
    ) -> Result<Vec<EvidenceRecord>, EngineError> {
        if self.evidence_read_only {
            return self.inner.evidence_for(kind, subject);
        }
        Self::evidence_unsupported()
    }

    fn latest_evidence(&self, kind: EvidenceKind) -> Result<Vec<EvidenceRecord>, EngineError> {
        if self.evidence_read_only {
            return self.inner.latest_evidence(kind);
        }
        Self::evidence_unsupported()
    }

    fn remove_evidence(&self, _kind: EvidenceKind, _subject: &str) -> Result<(), EngineError> {
        if self.evidence_read_only {
            return Err(EngineError::State(
                "simulated evidence write refusal".to_string(),
            ));
        }
        Self::evidence_unsupported()
    }
}

#[tokio::test]
async fn a_state_write_failure_is_fatal_not_silent() {
    let compilation = project_with_tests();
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(0);
    let store: Arc<dyn StateStore> =
        Arc::new(FailingStore::new(SqliteStateStore::in_memory().unwrap()));
    let runner = Runner::new(adapter.clone(), Some(store));
    let plan = plan_all(&compilation, adapter.clone()).await;
    let error = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .expect_err("a failed state write must stop the run");
    assert!(matches!(error, EngineError::State(_)), "{error}");
}

#[tokio::test]
async fn resume_full_rebuilds_when_incremental_strategy_changes() {
    // run A completes: `assay.events` bootstraps as incremental key(id) and
    // its materialisation record stores the strategy. run B changes the SQL
    // and is killed while the unrelated `main.slow` builds. Before resume
    // the strategy changes to append — the stored plan's `full_rebuild`
    // flag is stale, so resume must re-plan and full-rebuild rather than
    // merge.
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let dev = RunOptions {
        environment: Some("dev".to_string()),
        run_tests: false,
        ..Default::default()
    };
    let provider = events_provider();
    let build = |sql: &str, slow_sql: &str, strategy: IncrementalStrategy| {
        let compilation = compile_with_options(
            &SemanticProject::in_memory(vec![
                incremental_with(sql, strategy),
                model("main.slow", slow_sql),
            ]),
            &provider,
            &EmptySourceStateProvider,
        );
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let v1 = build(
        "select id, updated_at from external.events",
        "select 1 as id",
        IncrementalStrategy::Key {
            columns: vec!["id".to_string()],
        },
    );
    run_once(adapter.clone(), state.clone(), &v1, "dev").await;
    let created_for = |adapter: &FakeAdapter, target: &str| {
        adapter
            .created
            .lock()
            .unwrap()
            .iter()
            .filter(|created| created.as_str() == target)
            .count()
    };
    assert_eq!(created_for(&adapter, "assay.events"), 1, "bootstrap");
    assert!(adapter.merges.lock().unwrap().is_empty());

    // run B: changed SQL → a merge is planned; the process dies while
    // `main.slow` is still building.
    // `main.slow` also changes so run B has real work to interrupt.
    let v2 = build(
        "select id, updated_at from external.events where id > 0",
        "select 2 as id",
        IncrementalStrategy::Key {
            columns: vec!["id".to_string()],
        },
    );
    adapter.slow_target("main.slow", 1500);
    let plan2 =
        plan_all_with_state(&v2, adapter.clone(), state.clone(), Some("dev".to_string())).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        dev.clone(),
        Duration::from_millis(250),
    )
    .await;
    adapter.delay_for.lock().unwrap().remove("main.slow");
    assert_eq!(adapter.merges.lock().unwrap().len(), 1, "run B merged");

    // merge(id) → append while the run was interrupted.
    let v3 = build(
        "select id, updated_at from external.events where id > 0",
        "select 2 as id",
        IncrementalStrategy::Append,
    );
    let resumed = runner.resume(&v3, &run_id[..8], &dev).await.unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&resumed, "assay.events").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        adapter.merges.lock().unwrap().len(),
        1,
        "a strategy change must full-rebuild, not merge"
    );
    assert_eq!(
        created_for(&adapter, "assay.events"),
        2,
        "bootstrap + resumed full rebuild"
    );
}

#[tokio::test]
async fn resume_uses_the_current_watermark_for_time_window_models() {
    // run A completes and records watermark W1. run B changes the SQL and
    // is killed with W1 baked into its stored plan. An external process
    // advances the watermark to W2 before resume — the resumed append must
    // filter on W2, not the stored W1.
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_max_value("2026-09-10 00:00:00.000");
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let dev = RunOptions {
        environment: Some("dev".to_string()),
        run_tests: false,
        ..Default::default()
    };
    let provider = events_provider();
    let build = |sql: &str, slow_sql: &str| {
        let compilation = compile_with_options(
            &SemanticProject::in_memory(vec![
                incremental_with(
                    sql,
                    IncrementalStrategy::TimeWindow {
                        column: "updated_at".to_string(),
                        overlap_seconds: None,
                    },
                ),
                model("main.slow", slow_sql),
            ]),
            &provider,
            &EmptySourceStateProvider,
        );
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let v1 = build(
        "select id, updated_at from external.events",
        "select 1 as id",
    );
    run_once(adapter.clone(), state.clone(), &v1, "dev").await;
    assert_eq!(
        state.watermark("assay.events", Some("dev")).unwrap(),
        Some("2026-09-10 00:00:00.000".to_string())
    );

    // run B: both models change → a time-window append is planned against
    // W1 and `main.slow` builds; the process dies mid-`main.slow`.
    let v2 = build(
        "select id, updated_at from external.events where id > 0",
        "select 2 as id",
    );
    adapter.slow_target("main.slow", 1500);
    let plan2 =
        plan_all_with_state(&v2, adapter.clone(), state.clone(), Some("dev".to_string())).await;
    assert_eq!(
        plan2
            .models
            .iter()
            .find(|model| model.id == "assay.events")
            .unwrap()
            .watermark
            .as_deref(),
        Some("2026-09-10 00:00:00.000"),
        "the interrupted plan stored W1"
    );
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        dev.clone(),
        Duration::from_millis(250),
    )
    .await;
    adapter.delay_for.lock().unwrap().remove("main.slow");

    // The watermark moved on between the interruption and the resume, and
    // the model's SQL moved again so the earlier pass cannot be reused.
    state
        .set_watermark(
            "assay.events",
            Some("dev"),
            "2026-09-12 00:00:00.000",
            "external-process",
        )
        .unwrap();
    let v3 = build(
        "select id, updated_at from external.events where id > 1",
        "select 2 as id",
    );
    let resumed = runner.resume(&v3, &run_id[..8], &dev).await.unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    let appends = adapter.append_sqls.lock().unwrap().clone();
    let last = appends.last().expect("the resumed run appended");
    assert!(
        last.contains("2026-09-12"),
        "resume must read the current watermark, got: {last}"
    );
    assert!(
        !last.contains("2026-09-10"),
        "stale watermark leaked: {last}"
    );
}

#[tokio::test]
async fn resume_full_rebuilds_when_schema_change_requires_it() {
    // run A completes: `assay.events` is incremental append. run B changes
    // the SQL and is killed mid-`main.slow`. While interrupted the target
    // gains a column the desired schema drops — normal planning classifies
    // that as full-rebuild-required, and resume must reach the same verdict
    // instead of keeping the stored plan's append.
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let runner = Runner::new(adapter.clone(), Some(state.clone()));
    let dev = RunOptions {
        environment: Some("dev".to_string()),
        run_tests: false,
        ..Default::default()
    };
    let provider = events_provider();
    let build = |sql: &str, slow_sql: &str| {
        let compilation = compile_with_options(
            &SemanticProject::in_memory(vec![
                incremental_with(sql, IncrementalStrategy::Append),
                model("main.slow", slow_sql),
            ]),
            &provider,
            &EmptySourceStateProvider,
        );
        assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
        compilation
    };

    let v1 = build(
        "select id, updated_at from external.events",
        "select 1 as id",
    );
    run_once(adapter.clone(), state.clone(), &v1, "dev").await;
    let created_for = |adapter: &FakeAdapter, target: &str| {
        adapter
            .created
            .lock()
            .unwrap()
            .iter()
            .filter(|created| created.as_str() == target)
            .count()
    };
    assert_eq!(created_for(&adapter, "assay.events"), 1, "bootstrap");

    // run B: both models change → an append is planned and `main.slow`
    // rebuilds; killed mid-`main.slow`.
    let v2 = build(
        "select id, updated_at from external.events where id > 0",
        "select 2 as id",
    );
    adapter.slow_target("main.slow", 1500);
    let plan2 =
        plan_all_with_state(&v2, adapter.clone(), state.clone(), Some("dev".to_string())).await;
    let run_id = interrupt_apply(
        adapter.clone(),
        state.clone(),
        &v2,
        &plan2,
        dev.clone(),
        Duration::from_millis(250),
    )
    .await;
    adapter.delay_for.lock().unwrap().remove("main.slow");

    // The target gained a legacy column the desired schema drops — an
    // unsafe append that normal planning turns into a full rebuild.
    adapter.set_columns(vec![
        ColumnInfo {
            name: "id".to_string(),
            data_type: "bigint".to_string(),
            nullable: false,
        },
        ColumnInfo {
            name: "legacy".to_string(),
            data_type: "varchar".to_string(),
            nullable: true,
        },
    ]);
    let v3 = build(
        "select id, updated_at from external.events where id > 1",
        "select 2 as id",
    );
    let appends_before = adapter.appends.lock().unwrap().len();
    let resumed = runner.resume(&v3, &run_id[..8], &dev).await.unwrap();
    assert_eq!(resumed.status, ExecutionStatus::Passed);
    assert_eq!(
        model_result(&resumed, "assay.events").status,
        ExecutionStatus::Passed
    );
    assert_eq!(
        adapter.appends.lock().unwrap().len(),
        appends_before,
        "a full-rebuild-required schema change must not append"
    );
    assert_eq!(
        created_for(&adapter, "assay.events"),
        2,
        "bootstrap + resumed full rebuild"
    );
}

// ---------------------------------------------------------------------------
// Bundle 5: branch diffs and promotion records
// ---------------------------------------------------------------------------

fn version(hash: &str) -> phlo_transform_core::ModelVersion {
    phlo_transform_core::ModelVersion {
        hash: hash.to_string(),
        sql_hash: hash.to_string(),
        config_hash: "config".to_string(),
        contract_hash: "contract".to_string(),
        dependency_hash: "deps".to_string(),
        source_state_hash: "sources".to_string(),
        compiler_version: "0".to_string(),
        target_hash: "target".to_string(),
    }
}

fn materialized(model_id: &str, env: &str, hash: &str, target: &Relation) -> MaterializedRecord {
    materialized_at(model_id, Some(env), hash, target, "t")
}

fn materialized_at(
    model_id: &str,
    env: Option<&str>,
    hash: &str,
    target: &Relation,
    at: &str,
) -> MaterializedRecord {
    MaterializedRecord {
        model_id: model_id.to_string(),
        environment: env.map(|e| e.to_string()),
        version: version(hash),
        detail: None,
        target: target.display(),
        incremental_strategy: None,
        incremental_key: None,
        adapter: Some("fake".to_string()),
        output_identity: None,
        contract: None,
        // A materialisation today records its key evidence even when the
        // model has no key: an empty set, never an ambiguous NULL.
        effective_key: Some(Vec::new()),
        run_id: "run-1".to_string(),
        materialized_at: at.to_string(),
    }
}

/// The per-ref relation for a compiled model: same schema/table, the ref's
/// catalog — mirrors `branch_diff`'s retargeting of unrecorded targets.
fn ref_relation(catalog: &str, model: &phlo_transform_core::CompiledModel) -> Relation {
    Relation {
        catalog: Some(catalog.to_string()),
        schema: model.target.schema.clone(),
        table: model.target.table.clone(),
    }
}

fn branch_compilation() -> Compilation {
    let project = SemanticProject::in_memory(vec![
        model("main.same", "select 1 as id"),
        model("main.changed", "select * from main.same"),
        model("main.added", "select 1 as id"),
        model("main.inherited", "select 1 as id"),
        model("main.never", "select 1 as id"),
    ]);
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

fn branch_diff_request() -> BranchDiffRequest {
    BranchDiffRequest {
        candidate_ref: "ci/x".to_string(),
        base_ref: "main".to_string(),
        candidate_catalog: Some("phlo_ci_x".to_string()),
        base_catalog: Some("phlo_main".to_string()),
        deep: false,
        default_schema: Some("default".to_string()),
        candidate_hash: None,
        base_hash: None,
    }
}

#[tokio::test]
async fn branch_diff_classifies_datasets() {
    let compilation = branch_compilation();
    let adapter = Arc::new(FakeAdapter::default());
    let state = SqliteStateStore::in_memory().unwrap();
    let model = |name: &str| compilation.model_by_name(name).unwrap();

    // same: recorded on both refs with the same version; exists on both.
    let same_cand = ref_relation("phlo_ci_x", model("main.same"));
    let same_base = ref_relation("phlo_main", model("main.same"));
    state
        .record_materialized(&materialized("main.same", "ci/x", "v1", &same_cand))
        .unwrap();
    state
        .record_materialized(&materialized("main.same", "main", "v1", &same_base))
        .unwrap();
    adapter.existing.lock().unwrap().insert(same_cand.display());
    adapter.existing.lock().unwrap().insert(same_base.display());

    // changed: recorded on both with different versions.
    let changed_cand = ref_relation("phlo_ci_x", model("main.changed"));
    let changed_base = ref_relation("phlo_main", model("main.changed"));
    state
        .record_materialized(&materialized("main.changed", "ci/x", "v2", &changed_cand))
        .unwrap();
    state
        .record_materialized(&materialized("main.changed", "main", "v1", &changed_base))
        .unwrap();
    adapter
        .existing
        .lock()
        .unwrap()
        .insert(changed_cand.display());
    adapter
        .existing
        .lock()
        .unwrap()
        .insert(changed_base.display());

    // added: candidate only.
    let added_cand = ref_relation("phlo_ci_x", model("main.added"));
    state
        .record_materialized(&materialized("main.added", "ci/x", "v1", &added_cand))
        .unwrap();
    adapter
        .existing
        .lock()
        .unwrap()
        .insert(added_cand.display());

    // removed: materialised on base by a model no longer in the workspace —
    // the dataset surfaces through its record alone.
    let dropped_base = Relation {
        catalog: Some("phlo_main".to_string()),
        schema: "main".to_string(),
        table: "dropped".to_string(),
    };
    state
        .record_materialized(&materialized("main.dropped", "main", "v1", &dropped_base))
        .unwrap();
    adapter
        .existing
        .lock()
        .unwrap()
        .insert(dropped_base.display());

    // inherited: recorded on base only but visible on both refs — a Nessie
    // branch sees the base's table without rewriting it.
    let inh_cand = ref_relation("phlo_ci_x", model("main.inherited"));
    let inh_base = ref_relation("phlo_main", model("main.inherited"));
    state
        .record_materialized(&materialized("main.inherited", "main", "v1", &inh_base))
        .unwrap();
    adapter.existing.lock().unwrap().insert(inh_cand.display());
    adapter.existing.lock().unwrap().insert(inh_base.display());

    // never: in the workspace, materialised nowhere.
    let report = branch_diff(adapter, Some(&state), &compilation, &branch_diff_request())
        .await
        .unwrap();
    assert!(!report.deep);

    let status = |name: &str| {
        report
            .datasets
            .iter()
            .find(|dataset| dataset.dataset == name)
            .map(|dataset| dataset.status)
            .unwrap()
    };
    assert_eq!(status("main.same"), DatasetStatus::Unchanged);
    assert_eq!(status("main.changed"), DatasetStatus::Changed);
    assert_eq!(status("main.added"), DatasetStatus::Added);
    assert_eq!(status("main.dropped"), DatasetStatus::Removed);
    assert_eq!(status("main.inherited"), DatasetStatus::Unchanged);
    assert_eq!(status("main.never"), DatasetStatus::Absent);

    // Deterministic ordering by dataset name.
    let names: Vec<&str> = report
        .datasets
        .iter()
        .map(|dataset| dataset.dataset.as_str())
        .collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);

    // Lineage hooks: upstream model deps travel with the dataset entry.
    let changed = report
        .datasets
        .iter()
        .find(|dataset| dataset.dataset == "main.changed")
        .unwrap();
    assert_eq!(changed.upstream, vec!["main.same".to_string()]);
}

#[tokio::test]
async fn branch_diff_reports_schema_and_row_differences() {
    let compilation = branch_compilation();
    let adapter = Arc::new(FakeAdapter::default());
    let state = SqliteStateStore::in_memory().unwrap();
    let model = |name: &str| compilation.model_by_name(name).unwrap();

    let cand = ref_relation("phlo_ci_x", model("main.changed"));
    let base = ref_relation("phlo_main", model("main.changed"));
    state
        .record_materialized(&materialized("main.changed", "ci/x", "v2", &cand))
        .unwrap();
    state
        .record_materialized(&materialized("main.changed", "main", "v1", &base))
        .unwrap();
    adapter.existing.lock().unwrap().insert(cand.display());
    adapter.existing.lock().unwrap().insert(base.display());

    let col = |name: &str, data_type: &str, nullable: bool| ColumnInfo {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable,
    };
    adapter.set_relation_columns(
        &cand.display(),
        vec![col("id", "bigint", false), col("label", "varchar", true)],
    );
    adapter.set_relation_columns(
        &base.display(),
        vec![
            col("id", "integer", false),
            col("label", "varchar", false),
            col("legacy", "varchar", true),
        ],
    );
    adapter.set_row_count(&cand, 150);
    adapter.set_row_count(&base, 100);

    let report = branch_diff(adapter, Some(&state), &compilation, &branch_diff_request())
        .await
        .unwrap();

    let schema = report
        .schema_changes
        .iter()
        .find(|entry| entry.model == "main.changed")
        .expect("schema diff for main.changed");
    let kinds: BTreeMap<&str, &str> = schema
        .changes
        .iter()
        .map(|change| (change.column.as_str(), change.kind.as_str()))
        .collect();
    assert_eq!(kinds.get("id"), Some(&"changed"));
    assert_eq!(kinds.get("label"), Some(&"nullability"));
    assert_eq!(kinds.get("legacy"), Some(&"removed"));

    let rows = report
        .rows
        .iter()
        .find(|entry| entry.dataset == "main.changed")
        .expect("row diff for main.changed");
    assert_eq!(rows.base_rows, Some(100));
    assert_eq!(rows.candidate_rows, Some(150));
    assert_eq!(rows.delta, Some(50));
}

#[tokio::test]
async fn branch_diff_deep_runs_keyed_diffs_for_changed_models() {
    let mut keyed = model("main.changed", "select * from main.same");
    keyed.config.incremental = Some(IncrementalStrategy::Key {
        columns: vec!["id".to_string()],
    });
    let project = SemanticProject::in_memory(vec![model("main.same", "select 1 as id"), keyed]);
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    let state = SqliteStateStore::in_memory().unwrap();
    let changed = compilation.model_by_name("main.changed").unwrap();
    let cand = ref_relation("phlo_ci_x", changed);
    let base = ref_relation("phlo_main", changed);
    state
        .record_materialized(&materialized("main.changed", "ci/x", "v2", &cand))
        .unwrap();
    state
        .record_materialized(&materialized("main.changed", "main", "v1", &base))
        .unwrap();
    adapter.existing.lock().unwrap().insert(cand.display());
    adapter.existing.lock().unwrap().insert(base.display());

    let mut request = branch_diff_request();
    request.deep = true;
    let report = branch_diff(adapter, Some(&state), &compilation, &request)
        .await
        .unwrap();
    assert_eq!(report.diffs.len(), 1);
    assert_eq!(report.diffs[0].model, "main.changed");
    assert_eq!(report.diffs[0].key_columns, vec!["id".to_string()]);
    assert!(report.deep);
    assert!(report.passed);
}

#[tokio::test]
async fn branch_diff_deep_evaluates_declared_policies_on_keyless_models() {
    // A changed model with no stable key is normally skipped in deep mode —
    // but when it declares a diff policy, that policy must still be
    // evaluated. `require_keyed_diff` on a keyless model must fail the
    // report, not pass silently.
    let mut keyless = model("main.changed", "select * from main.same");
    keyless.config.diff = Some(DiffPolicySpec {
        require_keyed_diff: true,
        ..Default::default()
    });
    let project = SemanticProject::in_memory(vec![model("main.same", "select 1 as id"), keyless]);
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let adapter = Arc::new(FakeAdapter::default());
    let state = SqliteStateStore::in_memory().unwrap();
    let changed = compilation.model_by_name("main.changed").unwrap();
    let cand = ref_relation("phlo_ci_x", changed);
    let base = ref_relation("phlo_main", changed);
    state
        .record_materialized(&materialized("main.changed", "ci/x", "v2", &cand))
        .unwrap();
    state
        .record_materialized(&materialized("main.changed", "main", "v1", &base))
        .unwrap();
    adapter.existing.lock().unwrap().insert(cand.display());
    adapter.existing.lock().unwrap().insert(base.display());

    let mut request = branch_diff_request();
    request.deep = true;
    let report = branch_diff(adapter, Some(&state), &compilation, &request)
        .await
        .unwrap();
    assert_eq!(report.diffs.len(), 1);
    let diff = &report.diffs[0];
    assert!(diff.key_columns.is_empty());
    assert_eq!(diff.coverage, "aggregate (row counts only)");
    assert!(
        diff.policy_results
            .iter()
            .any(|result| result.policy == "require_keyed_diff" && !result.passed),
        "{:?}",
        diff.policy_results
    );
    assert!(!report.passed);
}

#[tokio::test]
async fn branch_diff_folds_default_environment_into_main() {
    // Runs on `main` with no `--ref` record under the default (unlabeled)
    // environment — `diff --to main` must still see them, or dropped models
    // never classify `removed` and `unchanged` degrades to `changed`.
    let compilation = branch_compilation();
    let adapter = Arc::new(FakeAdapter::default());
    let state = SqliteStateStore::in_memory().unwrap();
    let model = |name: &str| compilation.model_by_name(name).unwrap();

    // same: recorded on candidate "ci/x" and on base via a default-env run.
    let same_cand = ref_relation("phlo_ci_x", model("main.same"));
    let same_base = ref_relation("phlo_main", model("main.same"));
    state
        .record_materialized(&materialized("main.same", "ci/x", "v1", &same_cand))
        .unwrap();
    state
        .record_materialized(&materialized_at("main.same", None, "v1", &same_base, "t"))
        .unwrap();
    adapter.existing.lock().unwrap().insert(same_cand.display());
    adapter.existing.lock().unwrap().insert(same_base.display());

    // dropped: only a default-env record on base — surfaces as removed.
    let dropped_base = Relation {
        catalog: Some("phlo_main".to_string()),
        schema: "main".to_string(),
        table: "dropped".to_string(),
    };
    state
        .record_materialized(&materialized_at(
            "main.dropped",
            None,
            "v1",
            &dropped_base,
            "t",
        ))
        .unwrap();
    adapter
        .existing
        .lock()
        .unwrap()
        .insert(dropped_base.display());

    let report = branch_diff(adapter, Some(&state), &compilation, &branch_diff_request())
        .await
        .unwrap();
    let status = |name: &str| {
        report
            .datasets
            .iter()
            .find(|dataset| dataset.dataset == name)
            .map(|dataset| dataset.status)
    };
    assert_eq!(status("main.same"), Some(DatasetStatus::Unchanged));
    assert_eq!(status("main.dropped"), Some(DatasetStatus::Removed));
}

fn contract(names: &[&str]) -> ModelContract {
    ModelContract {
        enforced: true,
        columns: names
            .iter()
            .map(|name| ColumnContract {
                name: (*name).to_string(),
                data_type: None,
                nullable: None,
            })
            .collect(),
        renames: BTreeMap::new(),
    }
}

/// A contract change reports structurally — the removed column is breaking
/// and its lineage impact names the downstream consumer.
#[tokio::test]
async fn branch_diff_reports_contract_changes_and_impacts() {
    let mut base = model("main.base", "select 1 as id, 2 as legacy");
    base.contract = Some(contract(&["id"]));
    let downstream = model("main.down", "select id, legacy from main.base");
    let compilation = compile(&SemanticProject::in_memory(vec![base, downstream]));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    // The base environment recorded the contract while `legacy` was still
    // part of it.
    let state = SqliteStateStore::in_memory().unwrap();
    let relation = ref_relation("phlo_main", compilation.model_by_name("main.base").unwrap());
    let mut record = materialized("main.base", "main", "v1", &relation);
    record.contract = Some(contract(&["id", "legacy"]));
    state.record_materialized(&record).unwrap();

    let report = branch_diff(
        Arc::new(FakeAdapter::default()),
        Some(&state),
        &compilation,
        &branch_diff_request(),
    )
    .await
    .unwrap();

    let contract = report
        .contract_changes
        .iter()
        .find(|diff| diff.model == "main.base")
        .expect("contract diff for main.base");
    let removed = contract
        .changes
        .iter()
        .find(|change| change.column == "legacy")
        .expect("legacy change");
    assert_eq!(removed.kind, "removed");
    assert_eq!(removed.safety, ContractSafety::Breaking);

    let impact = report
        .impacts
        .iter()
        .find(|impact| impact.model == "main.base" && impact.column.as_deref() == Some("legacy"))
        .expect("impact for the breaking column");
    assert_eq!(impact.source, "contract");
    assert!(
        impact
            .downstream_models
            .iter()
            .any(|model| model == "main.down"),
        "expected main.down downstream of the broken column: {:?}",
        impact.downstream_models
    );
}

/// A rename declared through `[model.<name>.renames]` classifies as a
/// breaking change — it proves intent, not compatibility — and produces
/// a lineage impact.
#[tokio::test]
async fn branch_diff_declared_contract_rename_is_breaking() {
    let mut base = model("main.base", "select 1 as id, 2 as new_col");
    let mut desired = contract(&["id", "new_col"]);
    desired
        .renames
        .insert("new_col".to_string(), "legacy".to_string());
    base.contract = Some(desired);
    let compilation = compile(&SemanticProject::in_memory(vec![base]));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let state = SqliteStateStore::in_memory().unwrap();
    let relation = ref_relation("phlo_main", compilation.model_by_name("main.base").unwrap());
    let mut record = materialized("main.base", "main", "v1", &relation);
    record.contract = Some(contract(&["id", "legacy"]));
    state.record_materialized(&record).unwrap();

    let report = branch_diff(
        Arc::new(FakeAdapter::default()),
        Some(&state),
        &compilation,
        &branch_diff_request(),
    )
    .await
    .unwrap();

    let contract = report
        .contract_changes
        .iter()
        .find(|diff| diff.model == "main.base")
        .expect("contract diff");
    let renamed = contract
        .changes
        .iter()
        .find(|change| change.column == "new_col")
        .expect("new_col change");
    assert_eq!(renamed.kind, "renamed");
    // A declared rename proves intent, not compatibility: consumers
    // selecting `legacy` break, so promotion must gate on it.
    assert_eq!(renamed.safety, ContractSafety::Breaking);
    assert!(
        !report.impacts.is_empty(),
        "a breaking rename produces lineage impact"
    );
}

/// The historical key comes from the persisted `effective_key`, not the
/// incremental fields: a base materialised with only `unique(sample_id)`
/// remembers `[[sample_id]]`, so dropping the assertion reports a breaking
/// key removal and changing it reports a breaking key change.
#[tokio::test]
async fn branch_diff_reports_persisted_effective_key_changes() {
    // Base has no key in the workspace; the recorded materialisation had a
    // unique-only key — no incremental strategy at all.
    let keyless = model("main.base", "select 1 as id");
    let compilation = compile(&SemanticProject::in_memory(vec![keyless]));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let state = SqliteStateStore::in_memory().unwrap();
    let relation = ref_relation("phlo_main", compilation.model_by_name("main.base").unwrap());
    let mut record = materialized("main.base", "main", "v1", &relation);
    record.effective_key = Some(vec![vec!["sample_id".to_string()]]);
    state.record_materialized(&record).unwrap();

    let report = branch_diff(
        Arc::new(FakeAdapter::default()),
        Some(&state),
        &compilation,
        &branch_diff_request(),
    )
    .await
    .unwrap();
    let contract = report
        .contract_changes
        .iter()
        .find(|diff| diff.model == "main.base")
        .expect("key removal reports a contract diff");
    let removed = contract
        .changes
        .iter()
        .find(|change| change.kind == "key_removed")
        .expect("key_removed change");
    assert_eq!(removed.safety, ContractSafety::Breaking);

    // Changed: the workspace claims `unique(batch_id)` against the recorded
    // `unique(sample_id)` — breaking, not a fresh declaration.
    let mut keyed = model("main.base", "select 1 as id");
    keyed.directives.keys.push("batch_id".to_string());
    let compilation = compile(&SemanticProject::in_memory(vec![keyed]));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);

    let report = branch_diff(
        Arc::new(FakeAdapter::default()),
        Some(&state),
        &compilation,
        &branch_diff_request(),
    )
    .await
    .unwrap();
    let contract = report
        .contract_changes
        .iter()
        .find(|diff| diff.model == "main.base")
        .expect("key change reports a contract diff");
    let changed = contract
        .changes
        .iter()
        .find(|change| change.kind == "key_changed")
        .expect("key_changed change");
    assert_eq!(changed.safety, ContractSafety::Breaking);
}

/// The plan-level contract-change reason names the breaking columns rather
/// than reporting an opaque hash change.
#[test]
fn diff_reasons_describes_breaking_contract_changes() {
    let mut base = model("main.base", "select 1 as id, 2 as legacy");
    base.contract = Some(contract(&["id"]));
    let compilation = compile(&SemanticProject::in_memory(vec![base]));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let compiled = compilation.model_by_name("main.base").unwrap();

    let relation = Relation {
        catalog: Some("phlo_main".to_string()),
        schema: "main".to_string(),
        table: "base".to_string(),
    };
    let mut record = materialized("main.base", "main", "v9", &relation);
    record.contract = Some(contract(&["id", "legacy"]));

    let reasons = phlo_transform_engine::diff_reasons(compiled, &record);
    let reason = reasons
        .iter()
        .find(|reason| reason.kind == ReasonKind::ContractChange)
        .expect("contract change reason");
    assert!(
        reason.detail.contains("legacy") && reason.detail.contains("breaking"),
        "expected the breaking column named: {}",
        reason.detail
    );
}

#[test]
fn materialized_for_environment_merges_default_env_by_latest() {
    let state = SqliteStateStore::in_memory().unwrap();
    let target = Relation {
        catalog: Some("iceberg".to_string()),
        schema: "main".to_string(),
        table: "t".to_string(),
    };
    // An older explicit-"main" record and a newer default-env record: the
    // latest materialisation describes the physical table.
    state
        .record_materialized(&materialized_at(
            "main.t",
            Some("main"),
            "v1",
            &target,
            "2024-01-01T00:00:00Z",
        ))
        .unwrap();
    state
        .record_materialized(&materialized_at(
            "main.t",
            None,
            "v2",
            &target,
            "2024-06-01T00:00:00Z",
        ))
        .unwrap();
    let records = materialized_for_environment(&state, "main").unwrap();
    assert_eq!(records["main.t"].version.hash, "v2");

    // A different env does not fold in the default environment.
    let dev = materialized_for_environment(&state, "dev").unwrap();
    assert!(dev.is_empty());
}

/// Legacy rows carry variable-width fractions: `...:00Z` (exactly on the
/// second) sorts *after* `...:00.5Z` (500ms later) byte-wise, so the merge
/// must order by instant, not string. Otherwise the older `main` record
/// would shadow the default env's real last write.
#[test]
fn materialized_for_environment_orders_mixed_width_timestamps() {
    let state = SqliteStateStore::in_memory().unwrap();
    let target = Relation {
        catalog: Some("iceberg".to_string()),
        schema: "main".to_string(),
        table: "t".to_string(),
    };
    state
        .record_materialized(&materialized_at(
            "main.t",
            Some("main"),
            "v-old",
            &target,
            "2024-01-01T00:00:00Z",
        ))
        .unwrap();
    state
        .record_materialized(&materialized_at(
            "main.t",
            None,
            "v-new",
            &target,
            "2024-01-01T00:00:00.5Z",
        ))
        .unwrap();
    let records = materialized_for_environment(&state, "main").unwrap();
    assert_eq!(
        records["main.t"].version.hash, "v-new",
        "the chronologically later record must win, whatever the string width"
    );
}

/// Same hazard for seeds: `loaded_at` ordering across the `main`/default
/// fold must be chronological.
#[test]
fn seeds_for_environment_orders_mixed_width_timestamps() {
    let state = SqliteStateStore::in_memory().unwrap();
    let seed = |env: Option<&str>, hash: &str, at: &str| SeedRecord {
        name: "raw.events".to_string(),
        environment: env.map(str::to_string),
        content_hash: hash.to_string(),
        target: "iceberg.main.events".to_string(),
        run_id: "run-1".to_string(),
        loaded_at: at.to_string(),
    };
    state
        .record_seed(&seed(Some("main"), "h-old", "2024-01-01T00:00:00Z"))
        .unwrap();
    state
        .record_seed(&seed(None, "h-new", "2024-01-01T00:00:00.5Z"))
        .unwrap();
    let records = seeds_for_environment(&state, "main").unwrap();
    assert_eq!(records["raw.events"].content_hash, "h-new");
}

#[test]
fn promotion_records_persist_in_state() {
    let state = SqliteStateStore::in_memory().unwrap();
    let record = PromotionRecord {
        promotion_id: "promo-1".to_string(),
        candidate_ref: "ci/x".to_string(),
        candidate_hash: Some("bbb".to_string()),
        target_ref: "main".to_string(),
        target_hash_before: "aaa".to_string(),
        target_hash_after: Some("bbb".to_string()),
        plan_id: Some("plan-1".to_string()),
        run_id: Some("run-1".to_string()),
        dry_run: false,
        merged: true,
        conflicts: Vec::new(),
        gates: vec![phlo_transform_engine::GateResult {
            name: "run".to_string(),
            passed: true,
            detail: "run run-1 passed".to_string(),
        }],
        evidence: None,
        timestamp: "2024-01-01T00:00:00Z".to_string(),
        actor: None,
    };
    state.record_promotion(&record).unwrap();
    let promotions = state.promotions().unwrap();
    assert_eq!(promotions.len(), 1);
    assert_eq!(promotions[0].promotion_id, "promo-1");
    assert!(promotions[0].merged);
    assert_eq!(promotions[0].gates.len(), 1);
}

// ---------------------------------------------------------------------------
// Bundle 5: promotion gates
// ---------------------------------------------------------------------------

use phlo_transform_engine::{evaluate_gates, GateInput};
use phlo_transform_nessie::MergeOutcome;

fn passed_run() -> RunSummary {
    RunSummary {
        run_id: "run-1".to_string(),
        plan_id: "plan-1".to_string(),
        environment: None,
        started_at: "t".to_string(),
        finished_at: Some("t".to_string()),
        status: ExecutionStatus::Passed,
        model_count: 2,
        failed_count: 0,
        reference_hash: None,
    }
}

fn model_run(model_id: &str, status: ExecutionStatus) -> ModelRunRecord {
    ModelRunRecord {
        run_id: "run-1".to_string(),
        model_id: model_id.to_string(),
        materialization: "table".to_string(),
        action: "build".to_string(),
        status,
        started_at: "t".to_string(),
        finished_at: "t".to_string(),
        sql_hash: "h".to_string(),
        target: format!("cat.main.{model_id}"),
        desired_version: "v".to_string(),
        attempts: Vec::new(),
        query_id: None,
        error: None,
        error_category: None,
    }
}

fn test_run(test_id: &str, status: ExecutionStatus) -> TestRunRecord {
    TestRunRecord {
        run_id: "run-1".to_string(),
        test_id: test_id.to_string(),
        status,
        row_count: 0,
        query_id: None,
        error: None,
        error_category: None,
        started_at: "t".to_string(),
        finished_at: "t".to_string(),
    }
}

fn seed_run(name: &str, status: ExecutionStatus) -> SeedRunRecord {
    SeedRunRecord {
        run_id: "run-1".to_string(),
        name: name.to_string(),
        status,
        target: format!("cat.seeds.{name}"),
        attempts: Vec::new(),
        error: None,
        error_category: None,
        started_at: "t".to_string(),
        finished_at: "t".to_string(),
    }
}

/// A fully-green gate input: passed run, tests green, nothing blocked,
/// passing diff, stable target, clean merge check.
fn green_input() -> GateInput {
    GateInput {
        run: Some(passed_run()),
        model_runs: vec![model_run("m.a", ExecutionStatus::Passed)],
        seed_runs: vec![seed_run("countries", ExecutionStatus::Passed)],
        test_runs: vec![test_run("t.a", ExecutionStatus::Passed)],
        require_diff: true,
        diff_passed: Some(true),
        diff_rejected: None,
        breaking_schema_changes: Vec::new(),
        allow_breaking_schema: false,
        expected_target_hash: Some("aaa".to_string()),
        actual_target_hash: Some("aaa".to_string()),
        actual_candidate_hash: None,
        schema_audited: true,
        merge_check: Some(MergeOutcome::clean("bbb")),
    }
}

fn gate<'a>(
    report: &'a phlo_transform_engine::GateReport,
    name: &str,
) -> &'a phlo_transform_engine::GateResult {
    report
        .results
        .iter()
        .find(|result| result.name == name)
        .unwrap_or_else(|| panic!("gate {name} missing"))
}

#[test]
fn all_gates_pass_on_green_input() {
    let report = evaluate_gates(&green_input());
    assert!(report.passed);
    for name in [
        "run",
        "tests",
        "blocked",
        "schema",
        "data_diff",
        "base",
        "conflicts",
    ] {
        assert!(gate(&report, name).passed, "gate {name} should pass");
    }
}

#[test]
fn failed_tests_block_promotion() {
    let mut input = green_input();
    input.test_runs = vec![
        test_run("t.ok", ExecutionStatus::Passed),
        test_run("t.bad", ExecutionStatus::Failed),
    ];
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let tests = gate(&report, "tests");
    assert!(!tests.passed);
    assert!(tests.detail.contains("t.bad"), "{}", tests.detail);
}

#[test]
fn blocked_work_blocks_promotion() {
    let mut input = green_input();
    input.model_runs = vec![
        model_run("m.a", ExecutionStatus::Passed),
        model_run("m.b", ExecutionStatus::Blocked),
        model_run("m.c", ExecutionStatus::Cancelled),
    ];
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let blocked = gate(&report, "blocked");
    assert!(!blocked.passed);
    assert!(blocked.detail.contains("m.b"), "{}", blocked.detail);
    assert!(blocked.detail.contains("m.c"), "{}", blocked.detail);
}

#[test]
fn blocked_seed_blocks_promotion() {
    let mut input = green_input();
    input.seed_runs = vec![seed_run("countries", ExecutionStatus::Blocked)];
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let blocked = gate(&report, "blocked");
    assert!(!blocked.passed);
    assert!(blocked.detail.contains("countries"), "{}", blocked.detail);
}

#[test]
fn blocked_test_blocks_promotion() {
    // A test that never ran — blocked upstream or cancelled — is unverified
    // work, same as a blocked model.
    let mut input = green_input();
    input.test_runs = vec![
        test_run("t.ok", ExecutionStatus::Passed),
        test_run("t.skipped", ExecutionStatus::Blocked),
    ];
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let blocked = gate(&report, "blocked");
    assert!(!blocked.passed);
    assert!(blocked.detail.contains("t.skipped"), "{}", blocked.detail);
}

#[test]
fn missing_run_blocks_promotion() {
    let mut input = green_input();
    input.run = None;
    input.model_runs = Vec::new();
    input.test_runs = Vec::new();
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    assert!(!gate(&report, "run").passed);
    assert!(!gate(&report, "tests").passed);
    assert!(!gate(&report, "blocked").passed);
}

#[test]
fn failed_diff_blocks_promotion_when_required() {
    let mut input = green_input();
    input.diff_passed = Some(false);
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    assert!(!gate(&report, "data_diff").passed);
}

#[test]
fn stale_diff_artifact_blocks_promotion() {
    let mut input = green_input();
    input.diff_rejected = Some("branch diff is stale".to_string());
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let diff = gate(&report, "data_diff");
    assert!(!diff.passed);
    assert!(diff.detail.contains("stale"), "{}", diff.detail);
}

#[test]
fn stale_target_blocks_promotion() {
    let mut input = green_input();
    input.actual_target_hash = Some("zzz".to_string());
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let base = gate(&report, "base");
    assert!(!base.passed);
    assert!(base.detail.contains("advanced"), "{}", base.detail);
}

#[test]
fn merge_conflicts_block_promotion() {
    let mut input = green_input();
    input.merge_check = Some(MergeOutcome::conflict(
        "marts.orders",
        "content changed on both sides",
    ));
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let conflicts = gate(&report, "conflicts");
    assert!(!conflicts.passed);
    assert!(
        conflicts.detail.contains("marts.orders"),
        "{}",
        conflicts.detail
    );
}

#[test]
fn breaking_schema_blocks_unless_waived() {
    let mut input = green_input();
    input.breaking_schema_changes = vec!["m.a.id: removed".to_string()];
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    assert!(!gate(&report, "schema").passed);

    input.allow_breaking_schema = true;
    let report = evaluate_gates(&input);
    assert!(report.passed);
    assert!(gate(&report, "schema").passed);
}

#[test]
fn run_bound_to_the_candidate_commit_passes() {
    let mut input = green_input();
    input.run.as_mut().unwrap().reference_hash = Some("c1".to_string());
    input.actual_candidate_hash = Some("c1".to_string());
    let report = evaluate_gates(&input);
    let run = gate(&report, "run");
    assert!(run.passed, "{}", run.detail);
    assert!(run.detail.contains("c1"), "{}", run.detail);
}

#[test]
fn candidate_advanced_since_the_run_blocks_promotion() {
    // The run passed — but against c1, while the branch now heads at c2.
    // Whatever c2 contains was never validated.
    let mut input = green_input();
    input.run.as_mut().unwrap().reference_hash = Some("c1".to_string());
    input.actual_candidate_hash = Some("c2".to_string());
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let run = gate(&report, "run");
    assert!(!run.passed);
    assert!(run.detail.contains("c2"), "{}", run.detail);
    assert!(run.detail.contains("c1"), "{}", run.detail);
}

#[test]
fn run_without_a_recorded_commit_blocks_a_known_candidate() {
    // A pre-binding run record cannot prove which commit it validated.
    let mut input = green_input();
    input.actual_candidate_hash = Some("c1".to_string());
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let run = gate(&report, "run");
    assert!(!run.passed);
    assert!(run.detail.contains("unrecorded"), "{}", run.detail);
}

#[test]
fn unbound_candidate_still_passes_the_run_gate() {
    // Callers that cannot resolve the candidate head (no Nessie) keep the
    // pre-binding verdict — the commit-binding gate only fires when the
    // candidate hash is known.
    let mut input = green_input();
    input.run.as_mut().unwrap().reference_hash = Some("c1".to_string());
    let report = evaluate_gates(&input);
    assert!(gate(&report, "run").passed);
}

#[test]
fn unknown_base_provenance_blocks_promotion() {
    let mut input = green_input();
    input.expected_target_hash = None;
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let base = gate(&report, "base");
    assert!(!base.passed);
    assert!(base.detail.contains("provenance"), "{}", base.detail);
}

#[test]
fn missing_target_resolution_blocks_the_base_gate() {
    let mut input = green_input();
    input.actual_target_hash = None;
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    assert!(!gate(&report, "base").passed);
}

#[test]
fn unaudited_schema_blocks_promotion() {
    // No artifact inspected the pair: "no breaking changes" would be a claim
    // about an audit that never ran.
    let mut input = green_input();
    input.schema_audited = false;
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    let schema = gate(&report, "schema");
    assert!(!schema.passed);
    assert!(schema.detail.contains("not audited"), "{}", schema.detail);
}

#[test]
fn unaudited_schema_reports_why_the_evidence_was_rejected() {
    let mut input = green_input();
    input.schema_audited = false;
    input.diff_rejected = Some("branch diff is stale: `m.a` changed".to_string());
    let report = evaluate_gates(&input);
    let schema = gate(&report, "schema");
    assert!(!schema.passed);
    assert!(schema.detail.contains("stale"), "{}", schema.detail);
}

#[test]
fn a_schema_waiver_does_not_waive_unrelated_gates() {
    // The waiver covers breaking changes only — provenance and run-binding
    // failures still block.
    let mut input = green_input();
    input.breaking_schema_changes = vec!["m.a.id: removed".to_string()];
    input.allow_breaking_schema = true;
    input.expected_target_hash = None;
    input.actual_candidate_hash = Some("c2".to_string());
    let report = evaluate_gates(&input);
    assert!(!report.passed);
    assert!(gate(&report, "schema").passed, "waiver applies to schema");
    assert!(!gate(&report, "base").passed, "provenance still required");
    assert!(!gate(&report, "run").passed, "run binding still required");
}

#[test]
fn data_diff_gate_absent_when_not_required() {
    let mut input = green_input();
    input.require_diff = false;
    input.diff_passed = None;
    let report = evaluate_gates(&input);
    assert!(report.passed);
    assert!(report
        .results
        .iter()
        .all(|result| result.name != "data_diff"));
}

#[test]
fn gate_results_round_trip_through_json() {
    let report = evaluate_gates(&green_input());
    let json = serde_json::to_value(&report).expect("serialize");
    let names: Vec<&str> = json["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|result| result["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "run",
            "tests",
            "blocked",
            "schema",
            "data_diff",
            "base",
            "conflicts"
        ]
    );
    assert_eq!(json["passed"], true);
}

// ---------------------------------------------------------------------------
// Promotion provenance: EnvironmentSetup::created_from
// ---------------------------------------------------------------------------

use phlo_transform_nessie::{InMemoryNessie, NessieClient};

fn environment_spec(candidate: &str) -> EnvironmentSpec {
    EnvironmentSpec {
        base_ref: "main".to_string(),
        candidate_ref: candidate.to_string(),
        // A catalog-facing URI so `ensure_catalog` genuinely engages — the
        // FakeAdapter reports Unmanaged without one.
        nessie_uri: Some("http://nessie.invalid".to_string()),
        warehouse: None,
        catalog: Some("phlo_test".to_string()),
    }
}

#[tokio::test]
async fn a_branch_we_create_records_its_origin() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();

    let setup = ensure_environment(&nessie, &adapter, &environment_spec("ci/x"))
        .await
        .expect("provisioned");

    assert!(setup.created_branch);
    let origin = setup.created_from.expect("cut-from provenance");
    assert_eq!(origin.name, "main");
    assert_eq!(origin.hash, "aaa");
}

#[tokio::test]
async fn a_preexisting_branch_has_unknown_provenance() {
    // The branch exists but nobody recorded where it was cut from —
    // `ensure_environment` must not redefine its base as today's `main`.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "bbb").seed("ci/x", "ccc");
    let adapter = FakeAdapter::default();

    let setup = ensure_environment(&nessie, &adapter, &environment_spec("ci/x"))
        .await
        .expect("provisioned");

    assert!(!setup.created_branch);
    assert!(setup.created_from.is_none());
    // `base` still reports the current resolution — informational only.
    assert_eq!(setup.base.hash, "bbb");
}

#[tokio::test]
async fn the_base_ref_as_candidate_is_its_own_provenance() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();

    let setup = ensure_environment(&nessie, &adapter, &environment_spec("main"))
        .await
        .expect("provisioned");

    assert!(!setup.created_branch);
    assert_eq!(
        setup.created_from.as_ref().map(|base| base.hash.as_str()),
        Some("aaa")
    );
}

// ---------------------------------------------------------------------------
// Candidate catalog identity: collision-safe names + verified bindings
// ---------------------------------------------------------------------------

#[test]
fn catalog_names_for_punctuation_equivalent_refs_never_collide() {
    let slashed = catalog_name("ci/pr-1");
    let underscored = catalog_name("ci_pr_1");
    let dashed = catalog_name("ci-pr-1");
    // All three fold to the same readable prefix — the ref's own hash is
    // what keeps them on distinct physical catalogs.
    for name in [&slashed, &underscored, &dashed] {
        assert!(name.starts_with("phlo_ci_pr_1_"), "{name}");
    }
    assert_ne!(slashed, underscored);
    assert_ne!(slashed, dashed);
    assert_ne!(underscored, dashed);
    assert_eq!(catalog_name("ci/pr-1"), slashed, "names are deterministic");
}

#[test]
fn a_ref_with_no_readable_characters_still_gets_a_valid_name() {
    let name = catalog_name("!!!");
    assert!(name.starts_with("phlo_"), "{name}");
    assert!(name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'));
    assert_ne!(name, catalog_name("???"));
}

#[tokio::test]
async fn a_fresh_candidate_gets_the_generated_catalog_name() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();

    let setup = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/pr-1")
        },
    )
    .await
    .expect("provisioned");

    assert_eq!(setup.catalog, catalog_name("ci/pr-1"));
    assert_eq!(setup.catalog_status, CatalogStatus::Created);
}

#[tokio::test]
async fn a_rerun_of_the_same_candidate_reuses_its_recorded_catalog() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let spec = EnvironmentSpec {
        catalog: None,
        ..environment_spec("ci/pr-1")
    };

    let first = ensure_candidate(dir.path(), None, &nessie, &adapter, &spec)
        .await
        .expect("first provision");
    // The catalog now exists in the adapter: the second call reports
    // Unverified, and the recorded binding is what accepts it.
    let second = ensure_candidate(dir.path(), None, &nessie, &adapter, &spec)
        .await
        .expect("reprovision");

    assert_eq!(second.catalog, first.catalog);
    assert_eq!(second.catalog_status, CatalogStatus::Unverified);
    // Recorded cut-from provenance survives the rerun.
    assert_eq!(
        second.created_from.as_ref().map(|base| base.hash.as_str()),
        Some("aaa")
    );
}

#[tokio::test]
async fn an_unverified_catalog_recorded_for_this_ref_is_accepted() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    // `custom_cat` already exists — a later ensure reports Unverified.
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert("custom_cat".to_string());
    let dir = tempfile::tempdir().unwrap();
    // Recorded evidence: this workspace bound `ci/x` to `custom_cat` before.
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/x", "bbb"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: "custom_cat".to_string(),
            catalog_status: CatalogStatus::Created,
            // A legacy artifact: no ownership flag — `Created` is the only
            // evidence, so `owns_catalog()` falls back to it.
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let setup = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect("recorded binding is honoured");

    assert_eq!(setup.catalog, "custom_cat");
    assert_eq!(setup.catalog_status, CatalogStatus::Unverified);
    // The current call could not verify the catalog — but the recorded
    // evidence proves phlo created it, so ownership survives.
    assert!(setup.owns_catalog());
}

#[tokio::test]
async fn an_unverified_catalog_with_no_recorded_binding_is_refused() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert("foreign".to_string());
    let dir = tempfile::tempdir().unwrap();

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: Some("foreign".to_string()),
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("an existing foreign catalog must not be adopted on name alone");

    assert!(error.to_string().contains("cannot be verified"), "{error}");
}

#[tokio::test]
async fn an_unverified_generated_catalog_with_no_artifact_is_refused() {
    // The generated name is a public convention — a stale install, an
    // admin or a failed old run can mint `phlo_<ref>_<hash>` pointed at
    // some other Nessie ref. With no recorded binding the ensure must
    // refuse, roll back the branch it just created, and leave no
    // evidence claiming the binding.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert(catalog_name("ci/x"));
    let dir = tempfile::tempdir().unwrap();

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("a generated-name catalog is not adopted on name alone");

    assert!(error.to_string().contains("cannot be verified"), "{error}");
    assert!(
        nessie.get_reference("ci/x").await.unwrap().is_none(),
        "the branch created for a rejected catalog is rolled back"
    );
    assert!(
        read_environment_for(dir.path(), None, "ci/x")
            .expect("read")
            .is_none(),
        "no artifact claims a refused binding"
    );
}

#[tokio::test]
async fn a_legacy_unverified_artifact_does_not_vouch_for_a_generated_catalog() {
    // Artifacts written before `catalog_owned_by_phlo` existed can carry
    // `unverified` for a catalog adopted on the generated name alone —
    // the rule then in force trusted the name. The flag's absence marks
    // the record as unvetted: it cannot vouch for the binding, so
    // provisioning must refuse and roll back the branch it just created.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert(catalog_name("ci/x"));
    let dir = tempfile::tempdir().unwrap();
    // Written the way the pre-flag build wrote it: no
    // `catalog_owned_by_phlo` key at all.
    let writer = ArtifactWriter::for_workspace(dir.path());
    let artifacts = writer.directory().to_path_buf();
    std::fs::create_dir_all(&artifacts).expect("artifact dir");
    std::fs::write(
        artifacts.join(environment_artifact_name("ci/x")),
        serde_json::json!({
            "schema_version": 1,
            "environment": {
                "base": {"name": "main", "hash": "aaa", "kind": "branch"},
                "candidate": {"name": "ci/x", "hash": "bbb", "kind": "branch"},
                "created_from": {"name": "main", "hash": "aaa", "kind": "branch"},
                "created_branch": true,
                "catalog": catalog_name("ci/x"),
                "catalog_status": "unverified"
            }
        })
        .to_string(),
    )
    .expect("legacy artifact");

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("a flagless `unverified` record cannot vouch for the binding");

    assert!(error.to_string().contains("cannot be verified"), "{error}");
    assert!(
        nessie.get_reference("ci/x").await.unwrap().is_none(),
        "the branch created for a rejected catalog is rolled back"
    );
}

#[tokio::test]
async fn a_ref_create_artifact_does_not_adopt_a_stale_generated_catalog() {
    // `ref create` records the conventional name with `Unmanaged` status —
    // intent, written before any catalog existed. It cannot vouch for a
    // catalog that appeared later: an `Unverified` answer needs a binding
    // that observed the catalog, or an explicit non-conventional pin.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert(catalog_name("ci/x"));
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/x", "bbb"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: catalog_name("ci/x"),
            catalog_status: CatalogStatus::Unmanaged,
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("a ref-create intent is not a catalog binding");

    assert!(error.to_string().contains("cannot be verified"), "{error}");
}

#[tokio::test]
async fn a_catalog_claimed_by_another_candidate_is_refused() {
    let nessie = InMemoryNessie::new();
    nessie
        .seed("main", "aaa")
        .seed("ci/x", "bbb")
        .seed("ci/y", "ccc");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert("shared".to_string());
    let dir = tempfile::tempdir().unwrap();
    // `ci/y`'s evidence says `shared` is its catalog.
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/y", "ccc"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: "shared".to_string(),
            catalog_status: CatalogStatus::Created,
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: Some("shared".to_string()),
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("one catalog must never serve two candidate refs");

    assert!(
        error
            .to_string()
            .contains("already claimed by another candidate"),
        "{error}"
    );
}

#[tokio::test]
async fn a_fresh_catalog_name_claimed_by_another_candidate_is_refused() {
    // The catalog does not exist in the adapter — it would report Created —
    // but another candidate's evidence already claims the name. The claim
    // check precedes provisioning: a stale or conflicting artifact can never
    // let two refs share one physical catalog.
    let nessie = InMemoryNessie::new();
    nessie
        .seed("main", "aaa")
        .seed("ci/x", "bbb")
        .seed("ci/y", "ccc");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/y", "ccc"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: "claimed".to_string(),
            catalog_status: CatalogStatus::Created,
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: Some("claimed".to_string()),
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("recorded claims win over a fresh create");

    assert!(
        error
            .to_string()
            .contains("already claimed by another candidate"),
        "{error}"
    );
}

#[tokio::test]
async fn an_explicit_catalog_created_fresh_is_accepted() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();

    let setup = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: Some("pinned".to_string()),
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect("provisioned");

    assert_eq!(setup.catalog, "pinned");
    assert_eq!(setup.catalog_status, CatalogStatus::Created);
}

#[tokio::test]
async fn a_ref_create_artifact_does_not_silence_the_unmanaged_fail_closed() {
    // `ref create` cuts the branch and records the conventional catalog
    // name with `Unmanaged` status — an intent, not a provisioned binding.
    // On a non-provisioning adapter a later ensure must still fail closed:
    // treating the never-created catalog as a pin would silence the check
    // and the run would retarget to a catalog that does not exist.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    adapter.catalogs_unmanaged.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/x", "bbb"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: catalog_name("ci/x"),
            catalog_status: CatalogStatus::Unmanaged,
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let error = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect_err("an unmanaged conventional binding is intent, not a pin");

    assert!(
        matches!(error, EngineError::NotConfigured(_)),
        "expected NotConfigured, got {error}"
    );
}

#[tokio::test]
async fn a_recorded_user_named_binding_survives_an_unmanaged_adapter() {
    // The escape hatch: `ref create --catalog user_pinned` recorded a
    // user-named binding — the caller named the physical catalog and took
    // responsibility for it — so a later ensure still targets it even when
    // the adapter cannot provision (e.g. a manually attached DuckDB
    // database).
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    adapter.catalogs_unmanaged.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(
        dir.path(),
        None,
        &EnvironmentSetup {
            base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
            candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/x", "bbb"),
            created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
            created_branch: true,
            catalog: "user_pinned".to_string(),
            catalog_status: CatalogStatus::Unmanaged,
            catalog_owned_by_phlo: None,
        },
    )
    .expect("writes");

    let setup = ensure_candidate(
        dir.path(),
        None,
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect("a recorded user-named pin is honoured");

    assert_eq!(setup.catalog, "user_pinned");
    assert_eq!(setup.catalog_status, CatalogStatus::Unmanaged);
    assert!(!setup.owns_catalog());
}

fn recorded_setup(catalog: &str, status: CatalogStatus, owned: Option<bool>) -> EnvironmentSetup {
    EnvironmentSetup {
        base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
        candidate: phlo_transform_nessie::ReferenceInfo::branch("ci/x", "bbb"),
        created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
        created_branch: true,
        catalog: catalog.to_string(),
        catalog_status: status,
        catalog_owned_by_phlo: owned,
    }
}

#[tokio::test]
async fn cleanup_drops_a_catalog_phlo_owns_despite_unverified_status() {
    // The leak the ownership flag fixes: phlo created the catalog, a later
    // observation can only report Unverified — ownership was recorded at
    // provisioning, so cleanup still drops it.
    let nessie = InMemoryNessie::new();
    nessie.seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let setup = recorded_setup("cat_x", CatalogStatus::Unverified, Some(true));

    cleanup_candidate(
        dir.path(),
        None,
        Some(&adapter),
        &nessie,
        "ci/x",
        Some(&setup),
    )
    .await
    .expect("cleanup");

    assert!(
        adapter
            .executed
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql == "DROP CATALOG IF EXISTS \"cat_x\""),
        "an owned catalog is dropped even when its last status is Unverified"
    );
    assert!(nessie.get_reference("ci/x").await.unwrap().is_none());
}

#[tokio::test]
async fn cleanup_drops_a_legacy_created_catalog() {
    // Artifacts written before the ownership flag: `Created` is the only
    // ownership evidence they carry — enough to prove phlo made it.
    let nessie = InMemoryNessie::new();
    nessie.seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let setup = recorded_setup("cat_x", CatalogStatus::Created, None);

    cleanup_candidate(
        dir.path(),
        None,
        Some(&adapter),
        &nessie,
        "ci/x",
        Some(&setup),
    )
    .await
    .expect("cleanup");

    assert!(adapter
        .executed
        .lock()
        .unwrap()
        .iter()
        .any(|sql| sql == "DROP CATALOG IF EXISTS \"cat_x\""));
}

#[tokio::test]
async fn cleanup_quotes_the_catalog_identifier() {
    // The catalog name reaches `DROP CATALOG` through the adapter's
    // identifier quoting — a name containing a quote must not break or
    // alter the statement.
    let nessie = InMemoryNessie::new();
    nessie.seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let setup = recorded_setup("odd\"cat", CatalogStatus::Created, None);

    cleanup_candidate(
        dir.path(),
        None,
        Some(&adapter),
        &nessie,
        "ci/x",
        Some(&setup),
    )
    .await
    .expect("cleanup");

    assert!(adapter
        .executed
        .lock()
        .unwrap()
        .iter()
        .any(|sql| sql == "DROP CATALOG IF EXISTS \"odd\"\"cat\""));
}

#[tokio::test]
async fn a_missing_candidate_or_target_is_a_typed_not_found() {
    // Callers key the not-found surface (API013 / CLI not-found) off the
    // typed variant — not the message text.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let dir = tempfile::tempdir().unwrap();
    let compilation = compile(&SemanticProject::in_memory(vec![]));

    let missing_candidate = evaluate_promotion(
        dir.path(),
        &nessie,
        None,
        &compilation,
        "ghost",
        "main",
        &PromotionOptions::default(),
    )
    .await
    .err()
    .expect("a missing candidate is not-found");
    assert!(
        matches!(missing_candidate, EngineError::NotFound(_)),
        "{missing_candidate}"
    );

    let missing_target = evaluate_promotion(
        dir.path(),
        &nessie,
        None,
        &compilation,
        "main",
        "ghost",
        &PromotionOptions::default(),
    )
    .await
    .err()
    .expect("a missing target is not-found");
    assert!(
        matches!(missing_target, EngineError::NotFound(_)),
        "{missing_target}"
    );
}

#[tokio::test]
async fn cleanup_never_drops_a_catalog_phlo_does_not_own() {
    let nessie = InMemoryNessie::new();
    nessie.seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    // Unverified with no recorded ownership — an adopted catalog; someone
    // else may be using it.
    let setup = recorded_setup("foreign", CatalogStatus::Unverified, Some(false));

    cleanup_candidate(
        dir.path(),
        None,
        Some(&adapter),
        &nessie,
        "ci/x",
        Some(&setup),
    )
    .await
    .expect("branch deletion still succeeds");

    assert!(
        !adapter
            .executed
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql.contains("DROP CATALOG")),
        "a catalog phlo cannot prove it owns is left alone"
    );
    assert!(nessie.get_reference("ci/x").await.unwrap().is_none());
}

#[tokio::test]
async fn cleanup_without_environment_evidence_drops_no_catalog() {
    let nessie = InMemoryNessie::new();
    nessie.seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();

    cleanup_candidate(dir.path(), None, Some(&adapter), &nessie, "ci/x", None)
        .await
        .expect("branch deletion");

    assert!(
        !adapter
            .executed
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql.contains("DROP CATALOG")),
        "no recorded environment, no drop — the name would only be a guess"
    );
}

#[tokio::test]
async fn cleanup_on_an_already_deleted_branch_still_removes_evidence() {
    // The wedge this guards: a first cleanup deleted the branch and
    // catalog but failed before the evidence removal; a retry sees
    // NotFound on the branch and must still reach the removal — otherwise
    // the record is orphaned with no path that clears it.
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let nessie = InMemoryNessie::new(); // `ci/x` was never seeded — already gone
    let adapter = FakeAdapter::default();
    let setup = recorded_setup("cat_x", CatalogStatus::Created, Some(true));
    write_environment_artifacts(dir.path(), Some(&state), &setup).expect("writes");

    cleanup_candidate(
        dir.path(),
        Some(&state),
        Some(&adapter),
        &nessie,
        "ci/x",
        Some(&setup),
    )
    .await
    .expect("cleanup of an already-deleted branch is not a failure");

    assert!(
        state
            .evidence_for(EvidenceKind::Environment, "ci/x")
            .unwrap()
            .is_empty(),
        "the orphaned store record is removed"
    );
    assert!(
        !dir.path()
            .join(".phlo/transform")
            .join(environment_artifact_name("ci/x"))
            .exists(),
        "the orphaned artifact file is removed"
    );
    assert!(
        read_environment_for(dir.path(), Some(&state), "ci/x")
            .expect("read")
            .is_none(),
        "no binding survives for the deleted environment"
    );
}

// ---------------------------------------------------------------------------
// EnvironmentContext::resolve — the shared plan/run environment resolution
// ---------------------------------------------------------------------------

fn resolve_context<'a>(
    root: &'a Path,
    nessie: Option<&'a InMemoryNessie>,
    adapter: Option<&'a FakeAdapter>,
    nessie_uri: Option<&'a str>,
) -> EnvironmentContext<'a> {
    EnvironmentContext {
        root,
        nessie: nessie.map(|n| n as &dyn NessieClient),
        adapter: adapter.map(|a| a as &dyn Adapter),
        state: None,
        nessie_uri,
        warehouse: None,
        catalog: None,
    }
}

/// A minimal on-disk workspace — `resolve(ReadOnly)` recompiles it.
fn write_workspace(root: &Path) {
    std::fs::write(
        root.join("phlo.toml"),
        "[transform]\ndefault_materialization = \"table\"\n",
    )
    .expect("phlo.toml");
    let transforms = root.join("transforms").join("assay");
    std::fs::create_dir_all(&transforms).expect("dirs");
    std::fs::write(transforms.join("raw.sql"), "select 1 as id\n").expect("raw.sql");
}

#[tokio::test]
async fn a_read_only_resolve_never_provisions() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    write_workspace(dir.path());

    let target = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    )
    .resolve(Some("ci/pr-1"), "main", EnvironmentMode::ReadOnly)
    .await
    .expect("resolved");

    let expected = catalog_name("ci/pr-1");
    assert_eq!(target.catalog.as_deref(), Some(expected.as_str()));
    assert!(target.compilation.is_some());
    assert!(target.setup.is_none(), "nothing was provisioned");
    assert!(
        nessie.get_reference("ci/pr-1").await.unwrap().is_none(),
        "a preview must not create the branch"
    );
    assert!(
        adapter.catalogs.lock().unwrap().is_empty(),
        "a preview must not create the catalog"
    );
    assert!(read_environment_for(dir.path(), None, "ci/pr-1")
        .expect("read")
        .is_none());
}

#[tokio::test]
async fn read_only_and_ensure_resolve_the_same_physical_catalog() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    write_workspace(dir.path());
    let context = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    );

    let preview = context
        .resolve(Some("ci/pr-1"), "main", EnvironmentMode::ReadOnly)
        .await
        .expect("preview");
    let ensured = context
        .resolve(Some("ci/pr-1"), "main", EnvironmentMode::Ensure)
        .await
        .expect("ensured");

    assert_eq!(preview.catalog, ensured.catalog);
    assert_eq!(
        ensured.setup.as_ref().map(|setup| setup.catalog_status),
        Some(CatalogStatus::Created)
    );
    // After the ensure, a read resolves the recorded binding — same catalog.
    let after = context
        .resolve(Some("ci/pr-1"), "main", EnvironmentMode::ReadOnly)
        .await
        .expect("re-resolve");
    assert_eq!(after.catalog, ensured.catalog);
    assert!(after.setup.is_some(), "the recorded binding is returned");
}

#[tokio::test]
async fn a_candidate_compile_qualifies_source_references() {
    // A source written `external.feed` must compile to the environment's
    // catalog — left unqualified it would resolve through the session
    // catalog, which under a candidate is the wrong branch (or none at all).
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("phlo.toml"),
        "[transform]\ndefault_materialization = \"table\"\n",
    )
    .expect("phlo.toml");
    let transforms = dir.path().join("transforms").join("assay");
    std::fs::create_dir_all(&transforms).expect("dirs");
    std::fs::write(transforms.join("raw.sql"), "select * from external.feed\n").expect("raw.sql");

    let target = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    )
    .resolve(Some("ci/pr-1"), "main", EnvironmentMode::ReadOnly)
    .await
    .expect("resolved");

    let catalog = target.catalog.as_deref().expect("candidate catalog");
    let model = target
        .compilation
        .as_ref()
        .and_then(|compilation| compilation.model(&ModelId::parse("assay.raw").unwrap()))
        .expect("model");
    assert!(
        model
            .compiled_sql
            .contains(&format!("{catalog}.external.feed")),
        "{}",
        model.compiled_sql
    );
}

#[tokio::test]
async fn a_nessie_backed_environment_without_a_catalog_uri_fails_closed() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();

    for mode in [EnvironmentMode::ReadOnly, EnvironmentMode::Ensure] {
        let result = resolve_context(dir.path(), Some(&nessie), Some(&adapter), None)
            .resolve(Some("dev"), "main", mode)
            .await;
        match result {
            Err(error @ EngineError::NotConfigured(_)) => {
                assert!(error.to_string().contains("dev"), "{error}");
            }
            Err(error) => panic!("expected NotConfigured, got {error}"),
            Ok(_) => panic!("a claimed branch without provisioning capability must fail"),
        }
    }
}

#[tokio::test]
async fn a_non_provisioning_adapter_fails_read_only_and_ensure_the_same_way() {
    // `plan`/`test` must fail where a later `run` would: a generated
    // catalog the adapter cannot provision means the environment's
    // isolation can never be honoured — previewing it anyway would name a
    // target no run reaches.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    adapter.catalogs_unmanaged.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    write_workspace(dir.path());
    let context = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    );

    for mode in [EnvironmentMode::ReadOnly, EnvironmentMode::Ensure] {
        let result = context.resolve(Some("dev"), "main", mode).await;
        match result {
            Err(error @ EngineError::NotConfigured(_)) => {
                assert!(error.to_string().contains("dev"), "{error}");
            }
            Err(error) => panic!("expected NotConfigured, got {error}"),
            Ok(_) => panic!("a generated catalog needing unprovisionable provisioning must fail"),
        }
    }
    assert!(
        nessie.get_reference("dev").await.unwrap().is_none(),
        "a failed ensure must not leave a stray branch"
    );
}

#[tokio::test]
async fn a_pinned_catalog_resolves_without_provisioning_capability() {
    // The escape hatch in both modes: an explicit `--catalog` names a
    // user-managed catalog — nothing needs provisioning, so a
    // non-provisioning adapter resolves fine.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    adapter.catalogs_unmanaged.store(true, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    write_workspace(dir.path());
    let context = EnvironmentContext {
        catalog: Some("memory"),
        ..resolve_context(
            dir.path(),
            Some(&nessie),
            Some(&adapter),
            Some("http://nessie"),
        )
    };

    let preview = context
        .resolve(Some("dev"), "main", EnvironmentMode::ReadOnly)
        .await
        .expect("a pinned catalog previews on a non-provisioning adapter");
    assert_eq!(preview.catalog.as_deref(), Some("memory"));

    let ensured = context
        .resolve(Some("dev"), "main", EnvironmentMode::Ensure)
        .await
        .expect("a pinned catalog ensures on a non-provisioning adapter");
    assert_eq!(ensured.catalog.as_deref(), Some("memory"));
    assert_eq!(
        ensured.setup.as_ref().map(|setup| setup.catalog_status),
        Some(CatalogStatus::Unmanaged)
    );
}

#[tokio::test]
async fn a_recorded_binding_resolves_read_only_when_provisioning_is_lost() {
    // A recorded binding is a pin too: once phlo provisioned the catalog
    // the workspace stands behind it, so a preview resolves it even when
    // the adapter later cannot provision at all (e.g. catalog management
    // was revoked).
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    write_workspace(dir.path());
    let context = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    );

    let ensured = context
        .resolve(Some("dev"), "main", EnvironmentMode::Ensure)
        .await
        .expect("ensure while provisioning works");
    adapter.catalogs_unmanaged.store(true, Ordering::SeqCst);

    let preview = context
        .resolve(Some("dev"), "main", EnvironmentMode::ReadOnly)
        .await
        .expect("the recorded binding is honoured without provisioning");
    assert_eq!(preview.catalog, ensured.catalog);
}

#[tokio::test]
async fn a_nessie_less_environment_is_an_honest_label() {
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let target = resolve_context(dir.path(), None, Some(&adapter), None)
        .resolve(Some("dev"), "main", EnvironmentMode::Ensure)
        .await
        .expect("label-only mode resolves to the default target");
    assert!(target.compilation.is_none());
    assert!(target.catalog.is_none());
}

#[tokio::test]
async fn the_base_ref_is_not_a_candidate() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa");
    let adapter = FakeAdapter::default();
    let dir = tempfile::tempdir().unwrap();
    let target = resolve_context(
        dir.path(),
        Some(&nessie),
        Some(&adapter),
        Some("http://nessie"),
    )
    .resolve(Some("main"), "main", EnvironmentMode::Ensure)
    .await
    .expect("base ref");
    assert!(target.compilation.is_none());
    assert!(target.catalog.is_none());
}

// ---------------------------------------------------------------------------
// Scaling measurement — not a correctness gate. Run with:
//   cargo test -p phlo-transform-engine --test engine plan_scaling -- \
//     --ignored --nocapture
// Simulates warehouse round-trip latency (`delay_ms` per metadata probe) and
// counts the adapter calls a plan makes, at the workspace sizes the release
// benchmarks use.
// ---------------------------------------------------------------------------

/// `count` models across `layers` layers; every model in layer L reads all
/// of layer L-1's slice it depends on, so dependency depth is real.
fn scaled_project(count: usize, layers: usize) -> Compilation {
    let per_layer = count.div_ceil(layers);
    let mut models = Vec::with_capacity(count);
    for layer in 0..layers {
        for i in 0..per_layer {
            let index = layer * per_layer + i;
            if index >= count {
                break;
            }
            let sql = if layer == 0 {
                "select 1 as id".to_string()
            } else {
                let parent = (layer - 1) * per_layer + (i % per_layer);
                format!("select * from m{}.m{}", layer - 1, parent % count)
            };
            models.push(model(&format!("m{layer}.m{index}"), &sql));
        }
    }
    let compilation = compile(&SemanticProject::in_memory(models));
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    compilation
}

#[derive(Debug, Default)]
struct ScalingRow {
    models: usize,
    scenario: &'static str,
    millis: u128,
    calls: BTreeMap<String, usize>,
}

async fn measure_plan(models: usize, warm_state: bool, delay_ms: u64) -> ScalingRow {
    let compilation = scaled_project(models, 5);
    let adapter = Arc::new(FakeAdapter::with_delay(delay_ms));
    let state = warm_state.then(|| {
        let state = Arc::new(SqliteStateStore::in_memory().unwrap());
        for model in &compilation.models {
            let target = model.target.display();
            adapter.existing.lock().unwrap().insert(target.clone());
            adapter.set_output_identity(&target, "snap:live");
            state
                .record_materialized(&MaterializedRecord {
                    model_id: model.id.logical_name(),
                    environment: None,
                    version: model.version.clone(),
                    detail: None,
                    target,
                    incremental_strategy: None,
                    incremental_key: None,
                    adapter: Some("fake".to_string()),
                    output_identity: Some("snap:live".to_string()),
                    contract: None,
                    effective_key: None,
                    run_id: "run-0".to_string(),
                    materialized_at: "t".to_string(),
                })
                .unwrap();
        }
        state
    });
    let selected = Selection::all(&compilation);
    let started = std::time::Instant::now();
    let plan = Planner::new(adapter.clone(), state.map(|s| s as Arc<dyn StateStore>))
        .plan(&compilation, &selected, None, &PlanOptions::default())
        .await
        .expect("plan");
    let elapsed = started.elapsed();
    assert_eq!(plan.models.len(), compilation.models.len());
    ScalingRow {
        models,
        scenario: if delay_ms == 0 {
            "warm/nodelay"
        } else if warm_state {
            "warm"
        } else {
            "cold"
        },
        millis: elapsed.as_millis(),
        calls: adapter.metadata_calls(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "scaling measurement — run explicitly"]
async fn plan_scaling_adapter_metadata() {
    // 5ms per probe approximates a nearby Trino; real latency is often
    // worse. Cold = nothing exists and no state; warm = every model has a
    // recorded materialisation with a live output identity (the steady
    // state of `plan` on an established project).
    for models in [100usize, 1_000, 5_000] {
        for (warm, delay) in [(false, 5u64), (true, 5), (true, 0)] {
            let row = measure_plan(models, warm, delay).await;
            let total: usize = row.calls.values().sum();
            eprintln!(
                "plan scaling: {:>5} models {:>8}  {:>7}ms  {:>6} adapter calls  {:?}",
                row.models, row.scenario, row.millis, total, row.calls
            );
        }
    }
}

/// The planner batches warehouse metadata: one `relations_exist` answers
/// every model's existence probe; per-relation `relation_exists` and
/// `relation_columns` calls are never made.
#[tokio::test]
async fn plan_batches_metadata_round_trips() {
    let compilation = scaled_project(20, 4);
    let adapter = Arc::new(FakeAdapter::default());
    for model in &compilation.models {
        adapter
            .existing
            .lock()
            .unwrap()
            .insert(model.target.display());
    }
    let selection = Selection::all(&compilation);
    let plan = Planner::new(adapter.clone(), None)
        .plan(&compilation, &selection, None, &PlanOptions::default())
        .await
        .unwrap();
    assert_eq!(plan.models.len(), 20);
    let calls = adapter.metadata_calls();
    assert_eq!(
        calls.get("relations_exist").copied().unwrap_or(0),
        1,
        "{calls:?}"
    );
    assert!(!calls.contains_key("relation_exists"), "{calls:?}");
    assert!(!calls.contains_key("relation_columns"), "{calls:?}");
}

// ---------------------------------------------------------------------------
// Portable audit evidence — the state store is the authority, artifacts are
// exports. These cover the multi-machine/CI promotion path: evidence written
// by one workspace resolves for another against the same store.
// ---------------------------------------------------------------------------

fn evidence_setup(candidate_ref: &str, catalog: &str) -> EnvironmentSetup {
    EnvironmentSetup {
        base: phlo_transform_nessie::ReferenceInfo::branch("main", "aaa"),
        candidate: phlo_transform_nessie::ReferenceInfo::branch(candidate_ref, "bbb"),
        created_from: Some(phlo_transform_nessie::ReferenceInfo::branch("main", "aaa")),
        created_branch: true,
        catalog: catalog.to_string(),
        catalog_status: CatalogStatus::Created,
        catalog_owned_by_phlo: Some(true),
    }
}

#[test]
fn environment_evidence_resolves_from_the_store_without_local_artifacts() {
    // Workspace A provisions and persists; workspace B — another checkout or
    // CI stage sharing the state store — resolves the same binding with no
    // artifact files at all.
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();

    write_environment_artifacts(dir_a.path(), Some(&state), &evidence_setup("ci/x", "cat_x"))
        .expect("writes");

    let found = read_environment_for(dir_b.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("the store carries the binding");
    assert_eq!(found.catalog, "cat_x");
    assert_eq!(found.candidate.hash, "bbb");
    assert_eq!(
        found.created_from.as_ref().map(|base| base.hash.as_str()),
        Some("aaa"),
        "the cut-from provenance travels with the evidence"
    );
}

#[test]
fn artifact_only_environment_evidence_is_imported_into_the_store() {
    // A workspace written before the evidence table existed keeps working —
    // and its file evidence becomes portable the first time it is read.
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    write_environment_artifacts(dir.path(), None, &evidence_setup("ci/x", "cat_x"))
        .expect("legacy workspace writes files only");

    let found = read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("the artifact still resolves");
    assert_eq!(found.catalog, "cat_x");
    assert_eq!(
        state
            .evidence_for(EvidenceKind::Environment, "ci/x")
            .unwrap()
            .len(),
        1,
        "the file evidence was imported into the store"
    );

    // And from then on the store serves other workspaces directly.
    let dir_b = tempfile::tempdir().unwrap();
    let found = read_environment_for(dir_b.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("the imported record resolves elsewhere");
    assert_eq!(found.catalog, "cat_x");
}

#[test]
fn a_state_read_failure_fails_environment_resolution_closed() {
    // A store that errors is not "no evidence" — artifact files must not
    // silently stand in for a store that could hold a different truth.
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(dir.path(), None, &evidence_setup("ci/x", "cat_x"))
        .expect("writes");
    // FailingStore does not delegate the evidence methods — they error.
    let failing = FailingStore::new(SqliteStateStore::in_memory().unwrap());

    let error = read_environment_for(dir.path(), Some(&failing), "ci/x")
        .expect_err("a store read failure must not fall back to files");
    assert!(error.to_string().contains("evidence store"), "{error}");
}

#[test]
fn an_environment_artifact_that_cannot_reach_the_store_cannot_audit() {
    // With a store configured the store is the authority: a file whose
    // import cannot persist must not resolve the binding locally while
    // other machines sharing the store see no record of it.
    let dir = tempfile::tempdir().unwrap();
    write_environment_artifacts(dir.path(), None, &evidence_setup("ci/x", "cat_x"))
        .expect("file-only evidence");
    let refusing = FailingStore::read_only_evidence(SqliteStateStore::in_memory().unwrap());

    let error = read_environment_for(dir.path(), Some(&refusing), "ci/x")
        .expect_err("an unimportable artifact must not resolve the binding");
    assert!(error.to_string().contains("persist"), "{error}");
}

#[test]
fn a_branch_diff_artifact_that_cannot_reach_the_store_is_rejected() {
    // The file names this exact pair and — with a working store — would be
    // imported and audit. When the import cannot persist, the evidence is
    // rejected rather than passing gates the authority cannot confirm.
    let dir = tempfile::tempdir().unwrap();
    ArtifactWriter::for_workspace(dir.path())
        .write_branch_diff(&bound_branch_report("ci/x", "main", "bbb", "aaa"))
        .expect("artifact file");
    let refusing = FailingStore::read_only_evidence(SqliteStateStore::in_memory().unwrap());

    let evidence = phlo_transform_engine::audited_diff(
        dir.path(),
        Some(&refusing),
        "ci/x",
        "main",
        Some("bbb"),
        Some("aaa"),
    );
    let reason = evidence
        .diff_rejected
        .expect("unimportable evidence must be rejected");
    assert!(reason.contains("persist"), "{reason}");
    assert!(evidence.diff_passed.is_none());
}

#[test]
fn a_lineage_artifact_that_cannot_reach_the_store_is_rejected() {
    // Same on the lineage path: a fingerprinted artifact for this pair
    // would audit `current` once imported; an import the store refuses
    // marks the evidence stale instead.
    let dir = tempfile::tempdir().unwrap();
    let compilation = project_with_tests();
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&bound_lineage_artifact(
            "ci/x",
            "bbb",
            "main",
            "aaa",
            &compilation.lineage.fingerprint(),
        ))
        .expect("artifact file");
    let refusing = FailingStore::read_only_evidence(SqliteStateStore::in_memory().unwrap());

    let evidence = phlo_transform_engine::audited_lineage(
        dir.path(),
        Some(&refusing),
        "ci/x",
        "main",
        "bbb",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("evidence");
    assert_eq!(evidence.status, "stale");
    assert!(
        evidence
            .reason
            .as_deref()
            .expect("a rejection names the failure")
            .contains("persist"),
        "{:?}",
        evidence.reason
    );
}

#[test]
fn store_evidence_wins_over_a_stale_artifact() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    write_environment_artifacts(
        dir.path(),
        Some(&state),
        &evidence_setup("ci/x", "cat_store"),
    )
    .expect("writes");
    // The artifact files are then overwritten with a different binding —
    // the store's record is the authority and wins.
    write_environment_artifacts(dir.path(), None, &evidence_setup("ci/x", "cat_stale"))
        .expect("stale files written");

    let found = read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("setup");
    assert_eq!(found.catalog, "cat_store");
}

#[test]
fn an_unchanged_environment_binding_is_not_re_recorded() {
    // `ensure` runs on every `run --ref`/`apply --ref`; re-recording an
    // identical binding would grow the evidence table with rows that carry
    // no information. A changed binding still appends — the newest record
    // is the live one.
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let setup = evidence_setup("ci/x", "cat_x");

    write_environment_artifacts(dir.path(), Some(&state), &setup).expect("first write");
    write_environment_artifacts(dir.path(), Some(&state), &setup).expect("repeat write");
    assert_eq!(
        state
            .evidence_for(EvidenceKind::Environment, "ci/x")
            .unwrap()
            .len(),
        1,
        "an identical binding is not recorded twice"
    );

    let mut changed = evidence_setup("ci/x", "cat_y");
    changed.candidate.hash = "ccc".to_string();
    write_environment_artifacts(dir.path(), Some(&state), &changed).expect("changed write");
    let records = state
        .evidence_for(EvidenceKind::Environment, "ci/x")
        .unwrap();
    assert_eq!(records.len(), 2, "a changed binding appends a record");
    let found = read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("setup");
    assert_eq!(found.catalog, "cat_y", "the newest record is live");
}

#[test]
fn a_failed_evidence_write_leaves_the_existing_artifacts() {
    // The record is written before the files: when the store write fails,
    // the files are never touched — a file-first order would overwrite
    // them with a binding the older store record then masks.
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    write_environment_artifacts(dir.path(), Some(&state), &evidence_setup("ci/x", "cat_x"))
        .expect("the established binding");
    let failing = FailingStore::new(SqliteStateStore::in_memory().unwrap());

    write_environment_artifacts(
        dir.path(),
        Some(&failing),
        &evidence_setup("ci/x", "cat_new"),
    )
    .expect_err("a store failure must abort the write");

    let file = dir
        .path()
        .join(".phlo/transform")
        .join(environment_artifact_name("ci/x"));
    let text = std::fs::read_to_string(&file).expect("the earlier artifact is untouched");
    assert!(
        text.contains("cat_x") && !text.contains("cat_new"),
        "{text}"
    );
    let found = read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect("read")
        .expect("setup");
    assert_eq!(found.catalog, "cat_x", "the failed write changed nothing");
}

#[tokio::test]
async fn ensure_candidate_honours_a_binding_persisted_by_another_workspace() {
    // The portable half of provisioning: evidence A persisted resolves B's
    // ensure to the same physical catalog, with no artifacts on B's side.
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let adapter = FakeAdapter::default();
    adapter
        .catalogs
        .lock()
        .unwrap()
        .insert("shared_cat".to_string());
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let mut setup = evidence_setup("ci/x", "shared_cat");
    setup.catalog_status = CatalogStatus::Unmanaged;
    setup.catalog_owned_by_phlo = Some(false);
    write_environment_artifacts(dir_a.path(), Some(&state), &setup).expect("writes");

    let resolved = ensure_candidate(
        dir_b.path(),
        Some(&state),
        &nessie,
        &adapter,
        &EnvironmentSpec {
            catalog: None,
            ..environment_spec("ci/x")
        },
    )
    .await
    .expect("the recorded binding travels through the store");

    assert_eq!(resolved.catalog, "shared_cat");
}

#[test]
fn a_branch_diff_persisted_to_the_store_audits_without_the_artifact() {
    // `persist_branch_diff` writes the export file and the record; a
    // promotion on another machine (no files at all) audits the record.
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let report = bound_branch_report("ci/x", "main", "bbb", "aaa");
    persist_branch_diff(dir_a.path(), Some(&state), &report).expect("persists");

    let evidence = phlo_transform_engine::audited_diff(
        dir_b.path(),
        Some(&state),
        "ci/x",
        "main",
        Some("bbb"),
        Some("aaa"),
    );
    assert_eq!(
        evidence.diff_passed,
        Some(true),
        "{:?}",
        evidence.diff_rejected
    );
    assert!(evidence.diff_rejected.is_none());
    assert!(evidence.schema_audited);
    assert_eq!(evidence.audited_base_hash.as_deref(), Some("aaa"));
}

#[test]
fn a_branch_diff_store_read_failure_rejects_the_evidence() {
    // An unreachable store cannot read as "no diff" — the promotion sees a
    // rejection naming the rerun, never a silent pass or miss.
    let dir = tempfile::tempdir().unwrap();
    let failing = FailingStore::new(SqliteStateStore::in_memory().unwrap());

    let evidence = phlo_transform_engine::audited_diff(
        dir.path(),
        Some(&failing),
        "ci/x",
        "main",
        Some("bbb"),
        Some("aaa"),
    );
    let reason = evidence
        .diff_rejected
        .expect("a store failure must reject the evidence");
    assert!(reason.contains("evidence store"), "{reason}");
}

#[test]
fn remove_environment_artifacts_clears_the_store_records() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    write_environment_artifacts(dir.path(), Some(&state), &evidence_setup("ci/x", "cat_x"))
        .expect("writes");
    assert_eq!(
        state
            .evidence_for(EvidenceKind::Environment, "ci/x")
            .unwrap()
            .len(),
        1
    );

    phlo_transform_engine::remove_environment_artifacts(dir.path(), Some(&state), "ci/x")
        .expect("removal");

    assert!(state
        .evidence_for(EvidenceKind::Environment, "ci/x")
        .unwrap()
        .is_empty());
    assert!(read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect("read")
        .is_none());
}

fn bound_branch_report(
    candidate: &str,
    base: &str,
    candidate_hash: &str,
    base_hash: &str,
) -> BranchDiffReport {
    BranchDiffReport {
        candidate_ref: candidate.to_string(),
        base_ref: base.to_string(),
        candidate_hash: Some(candidate_hash.to_string()),
        base_hash: Some(base_hash.to_string()),
        datasets: Vec::new(),
        schema_changes: Vec::new(),
        contract_changes: Vec::new(),
        impacts: Vec::new(),
        rows: Vec::new(),
        diffs: Vec::new(),
        deep: true,
        passed: true,
        started_at: "t".to_string(),
        finished_at: "t".to_string(),
    }
}

/// A lineage artifact bound to a Nessie pair and fingerprinted for the
/// given compilation — the shape `lineage --diff` persists.
fn bound_lineage_artifact(
    candidate: &str,
    candidate_hash: &str,
    target: &str,
    target_hash: &str,
    lineage_hash: &str,
) -> LineageDiffArtifact {
    LineageDiffArtifact {
        schema_version: SCHEMA_VERSION,
        base_kind: "ref".to_string(),
        base_ref: target.to_string(),
        base_commit: "git-base".to_string(),
        candidate: CandidateProvenance {
            git_ref: Some(candidate.to_string()),
            head: Some("git-head".to_string()),
            dirty: false,
            lineage_hash: Some(lineage_hash.to_string()),
            model_versions: BTreeMap::new(),
        },
        environment: Some(LineageEnvironment {
            candidate_ref: candidate.to_string(),
            candidate_hash: candidate_hash.to_string(),
            target_ref: target.to_string(),
            target_hash: target_hash.to_string(),
        }),
        diff: phlo_transform_core::LineageDiff::default(),
        created_at: Some("2026-01-01T00:00:00Z".to_string()),
    }
}

#[test]
fn lineage_evidence_written_in_one_workspace_audits_in_another() {
    // Workspace A writes the artifact; its audit imports the record into the
    // shared store; workspace B audits the store record alone.
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let artifact = bound_lineage_artifact(
        "ci/x",
        "bbb",
        "main",
        "aaa",
        &compilation.lineage.fingerprint(),
    );
    ArtifactWriter::for_workspace(dir_a.path())
        .write_lineage_diff(&artifact)
        .expect("artifact writes");

    // A's first read imports the file evidence.
    let evidence = phlo_transform_engine::audited_lineage(
        dir_a.path(),
        Some(&state),
        "ci/x",
        "main",
        "bbb",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("evidence");
    assert_eq!(evidence.status, "current", "{:?}", evidence.reason);
    assert_eq!(
        state
            .evidence_for(EvidenceKind::LineageDiff, "ci/x")
            .unwrap()
            .len(),
        1
    );

    // B — no artifact — audits the store record to the same verdict.
    let evidence = phlo_transform_engine::audited_lineage(
        dir_b.path(),
        Some(&state),
        "ci/x",
        "main",
        "bbb",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("evidence");
    assert_eq!(evidence.status, "current", "{:?}", evidence.reason);
}

#[test]
fn a_store_recorded_lineage_diff_still_rejects_a_moved_candidate() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let artifact = bound_lineage_artifact(
        "ci/x",
        "bbb",
        "main",
        "aaa",
        &compilation.lineage.fingerprint(),
    );
    ArtifactWriter::for_workspace(dir_a.path())
        .write_lineage_diff(&artifact)
        .expect("artifact writes");
    phlo_transform_engine::audited_lineage(
        dir_a.path(),
        Some(&state),
        "ci/x",
        "main",
        "bbb",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("evidence");

    // The branch advanced past what the diff audited — the portable record
    // must reject the same way the file would have.
    let evidence = phlo_transform_engine::audited_lineage(
        dir_b.path(),
        Some(&state),
        "ci/x",
        "main",
        "ccc",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("evidence");
    assert_eq!(evidence.status, "stale");
    assert!(
        evidence.reason.as_deref().unwrap().contains("moved"),
        "{:?}",
        evidence.reason
    );
}

/// The release-blocking scenario: machine A provisions the candidate, runs
/// it, and audits it; machine B — a separate workspace sharing only the
/// state store — evaluates and promotes with no copied artifacts.
#[tokio::test]
async fn a_promotion_evaluates_evidence_written_by_another_workspace() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_path = tempfile::tempdir().unwrap().path().join("state.db");
    let state_a = SqliteStateStore::open(&state_path).unwrap();
    let state_b = SqliteStateStore::open(&state_path).unwrap();
    let compilation = project_with_tests();

    // A's side: environment evidence, a bound passing run, a deep diff, and
    // a lineage audit — everything promotion consumes, persisted to the
    // shared store.
    write_environment_artifacts(
        dir_a.path(),
        Some(&state_a),
        &evidence_setup("ci/x", "cat_x"),
    )
    .expect("environment evidence");
    state_a
        .start_run(
            &RunRecord {
                run_id: "run-a".to_string(),
                plan_id: "plan-a".to_string(),
                environment: Some("ci/x".to_string()),
                reference_hash: None,
                started_at: "t".to_string(),
                finished_at: None,
                status: ExecutionStatus::Running,
                model_count: 1,
                failed_count: 0,
            },
            &StoredPlan {
                options: Default::default(),
                plan_id: "plan-a".to_string(),
                environment: Some("ci/x".to_string()),
                models: Vec::new(),
                seeds: Vec::new(),
                tests: Vec::new(),
            },
        )
        .expect("start run");
    state_a
        .record_model(&ModelRunRecord {
            run_id: "run-a".to_string(),
            model_id: "assay.raw".to_string(),
            materialization: "table".to_string(),
            action: "build".to_string(),
            status: ExecutionStatus::Passed,
            started_at: "t".to_string(),
            finished_at: "t".to_string(),
            sql_hash: "h".to_string(),
            target: "cat_x.assay.raw".to_string(),
            desired_version: "v".to_string(),
            attempts: Vec::new(),
            query_id: None,
            error: None,
            error_category: None,
        })
        .expect("model run");
    state_a
        .finish_run("run-a", ExecutionStatus::Passed, "t", 0)
        .expect("finish run");
    state_a
        .bind_run_reference_hash("run-a", "bbb")
        .expect("bind head");
    persist_branch_diff(
        dir_a.path(),
        Some(&state_a),
        &bound_branch_report("ci/x", "main", "bbb", "aaa"),
    )
    .expect("diff evidence");
    let lineage = bound_lineage_artifact(
        "ci/x",
        "bbb",
        "main",
        "aaa",
        &compilation.lineage.fingerprint(),
    );
    ArtifactWriter::for_workspace(dir_a.path())
        .write_lineage_diff(&lineage)
        .expect("lineage artifact");
    phlo_transform_engine::audited_lineage(
        dir_a.path(),
        Some(&state_a),
        "ci/x",
        "main",
        "bbb",
        "aaa",
        Some(&compilation.lineage.fingerprint()),
    )
    .expect("lineage audit imports the record");

    // B's side: a fresh store handle on the same database, an empty
    // workspace — the evaluation must see A's evidence.
    let evaluation = evaluate_promotion(
        dir_b.path(),
        &nessie,
        Some(&state_b),
        &compilation,
        "ci/x",
        "main",
        &PromotionOptions {
            require_diff: true,
            allow_breaking_schema: false,
        },
    )
    .await
    .expect("evaluates");

    assert!(
        evaluation.gates.passed,
        "{:?}",
        evaluation
            .gates
            .results
            .iter()
            .map(|result| format!("{}: {}", result.name, result.detail))
            .collect::<Vec<_>>()
    );
    assert_eq!(evaluation.audit.diff_passed, Some(true));
    assert_eq!(
        evaluation
            .environment
            .as_ref()
            .map(|setup| setup.catalog.as_str()),
        Some("cat_x"),
        "the environment binding resolved from shared state"
    );
    assert_eq!(
        evaluation.lineage.as_ref().map(|entry| entry.status),
        Some("current")
    );
}

/// The id a promotion records must be the row the audit actually resolved
/// — not whatever a second query would find after a concurrent writer
/// landed newer evidence. The id travels with the read that consulted it.
#[test]
fn audit_evidence_ids_name_the_record_the_audit_consulted() {
    let state = SqliteStateStore::in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let report = bound_branch_report("ci/x", "main", "bbb", "aaa");
    state
        .record_evidence(&branch_store_record(&report, "ev-first"))
        .expect("the first audit lands");

    let audit =
        phlo_transform_engine::audited_diff(dir.path(), Some(&state), "ci/x", "main", None, None);
    assert_eq!(audit.diff_evidence_id.as_deref(), Some("ev-first"));

    // A concurrent writer lands a newer audit of the same pair — a fresh
    // resolution names it, proving the id tracks the consulted row rather
    // than being a stable alias for "the pair".
    let mut newer = bound_branch_report("ci/x", "main", "bbb", "aaa");
    newer.finished_at = "t9".to_string();
    state
        .record_evidence(&branch_store_record(&newer, "ev-second"))
        .expect("the newer audit lands");
    let audit =
        phlo_transform_engine::audited_diff(dir.path(), Some(&state), "ci/x", "main", None, None);
    assert_eq!(audit.diff_evidence_id.as_deref(), Some("ev-second"));
}

/// The end-to-end form of the race: an evaluation resolves evidence A, a
/// concurrent writer lands evidence B for the same pair, and the promotion
/// record must still name A — the rows the gates consulted. The ids are
/// captured by the audit-resolution reads themselves, so nothing re-queries
/// the store for them afterwards.
#[tokio::test]
async fn a_promotion_records_the_evidence_ids_the_gates_evaluated() {
    let nessie = InMemoryNessie::new();
    nessie.seed("main", "aaa").seed("ci/x", "bbb");
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();

    write_environment_artifacts(dir.path(), Some(&state), &evidence_setup("ci/x", "cat_x"))
        .expect("environment evidence");
    state
        .start_run(
            &RunRecord {
                run_id: "run-a".to_string(),
                plan_id: "plan-a".to_string(),
                environment: Some("ci/x".to_string()),
                reference_hash: None,
                started_at: "t".to_string(),
                finished_at: None,
                status: ExecutionStatus::Running,
                model_count: 1,
                failed_count: 0,
            },
            &StoredPlan {
                options: Default::default(),
                plan_id: "plan-a".to_string(),
                environment: Some("ci/x".to_string()),
                models: Vec::new(),
                seeds: Vec::new(),
                tests: Vec::new(),
            },
        )
        .expect("start run");
    state
        .finish_run("run-a", ExecutionStatus::Passed, "t", 0)
        .expect("finish run");
    state
        .bind_run_reference_hash("run-a", "bbb")
        .expect("bind head");
    state
        .record_evidence(&branch_store_record(
            &bound_branch_report("ci/x", "main", "bbb", "aaa"),
            "ev-diff",
        ))
        .expect("diff evidence");
    state
        .record_evidence(&lineage_store_record(
            &bound_lineage_artifact(
                "ci/x",
                "bbb",
                "main",
                "aaa",
                &compilation.lineage.fingerprint(),
            ),
            "ev-lineage",
        ))
        .expect("lineage evidence");
    let environment_id = state
        .evidence_for(EvidenceKind::Environment, "ci/x")
        .unwrap()
        .first()
        .expect("environment record")
        .evidence_id
        .clone();

    let evaluation = evaluate_promotion(
        dir.path(),
        &nessie,
        Some(&state),
        &compilation,
        "ci/x",
        "main",
        &PromotionOptions {
            require_diff: true,
            allow_breaking_schema: false,
        },
    )
    .await
    .expect("evaluates");
    assert!(evaluation.gates.passed, "{:?}", evaluation.gates.results);
    assert_eq!(
        evaluation.evidence.branch_diff.as_deref(),
        Some("ev-diff"),
        "the evaluation names the row the audit read"
    );
    assert_eq!(
        evaluation.evidence.lineage_diff.as_deref(),
        Some("ev-lineage")
    );
    assert_eq!(
        evaluation.evidence.environment.as_deref(),
        Some(environment_id.as_str())
    );

    // A concurrent writer lands a newer branch-diff audit for the same
    // pair before the merge completes.
    let mut newer = bound_branch_report("ci/x", "main", "bbb", "aaa");
    newer.finished_at = "t9".to_string();
    state
        .record_evidence(&branch_store_record(&newer, "ev-diff-later"))
        .expect("a newer audit lands");

    let request = evaluation.request(
        &PromotionOptions {
            require_diff: true,
            allow_breaking_schema: false,
        },
        None,
    );
    let record = phlo_transform_engine::promote(&nessie, &request)
        .await
        .expect("promotes");
    let evidence = record.evidence.expect("the record carries provenance");
    assert_eq!(
        evidence.branch_diff.as_deref(),
        Some("ev-diff"),
        "the record names the evaluated evidence, not the newer row"
    );
    assert_eq!(evidence.lineage_diff.as_deref(), Some("ev-lineage"));
    assert_eq!(
        evidence.environment.as_deref(),
        Some(environment_id.as_str())
    );
}

/// The evidence record a bound lineage artifact maps to — what the store
/// holds once `lineage --diff` persists it.
fn lineage_store_record(artifact: &LineageDiffArtifact, evidence_id: &str) -> EvidenceRecord {
    let binding = artifact.environment.as_ref().expect("bound artifact");
    EvidenceRecord {
        evidence_id: evidence_id.to_string(),
        kind: EvidenceKind::LineageDiff,
        subject: binding.candidate_ref.clone(),
        target_ref: binding.target_ref.clone(),
        candidate_hash: Some(binding.candidate_hash.clone()),
        target_hash: Some(binding.target_hash.clone()),
        fingerprint: artifact.candidate.lineage_hash.clone(),
        payload: serde_json::to_value(artifact).expect("serialises"),
        run_id: None,
        created_at: artifact
            .created_at
            .clone()
            .expect("bound artifacts carry created_at"),
    }
}

/// The evidence record a bound branch-diff report maps to — what the
/// store holds once `diff --from --to` persists it.
fn branch_store_record(report: &BranchDiffReport, evidence_id: &str) -> EvidenceRecord {
    EvidenceRecord {
        evidence_id: evidence_id.to_string(),
        kind: EvidenceKind::BranchDiff,
        subject: report.candidate_ref.clone(),
        target_ref: report.base_ref.clone(),
        candidate_hash: report.candidate_hash.clone(),
        target_hash: report.base_hash.clone(),
        fingerprint: None,
        payload: serde_json::to_value(report).expect("serialises"),
        run_id: None,
        created_at: report.finished_at.clone(),
    }
}

/// `lineage_diff.json` is a single slot — a diff run for one candidate
/// overwrites the previous one. A newer file produced for a *different*
/// candidate must not shadow this candidate's store record: the multi-candidate
/// CI flow this feature exists for would otherwise report a current audit as
/// stale.
#[test]
fn a_newer_lineage_artifact_for_another_candidate_does_not_mask_the_store_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();

    // ci/a's audit exists only in the store (e.g. produced by another CI
    // stage): bound to ci/a -> main at these commits.
    let a = bound_lineage_artifact("ci/a", "aaa-head", "main", "main-head", &fingerprint);
    state
        .record_evidence(&lineage_store_record(&a, "a-rec"))
        .expect("store record");

    // This workspace's lineage_diff.json is for ci/b — and it is NEWER
    // (a `lineage --diff` for ci/b ran after ci/a's audit).
    let mut b = bound_lineage_artifact("ci/b", "bbb-head", "main", "main-head", &fingerprint);
    b.created_at = Some("2026-02-01T00:00:00Z".to_string());
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&b)
        .expect("artifact writes");

    // Auditing ci/a must see ci/a's store record — the file says nothing
    // about ci/a and must not shadow it.
    let evidence = phlo_transform_engine::audited_lineage(
        dir.path(),
        Some(&state),
        "ci/a",
        "main",
        "aaa-head",
        "main-head",
        Some(&fingerprint),
    )
    .expect("evidence");
    assert_eq!(
        evidence.status, "current",
        "the store's current record for ci/a was masked by ci/b's newer artifact: {:?}",
        evidence.reason
    );
    // And the file's evidence imported under its own subject — ci/b's
    // audit is portable from here on.
    assert_eq!(
        state
            .evidence_for(EvidenceKind::LineageDiff, "ci/b")
            .unwrap()
            .len(),
        1
    );
}

/// Auditing a candidate whose only lineage evidence is a file for a
/// different subject imports that file once — not again on every read.
#[test]
fn a_lineage_artifact_for_another_candidate_imports_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();
    let b = bound_lineage_artifact("ci/b", "bbb-head", "main", "main-head", &fingerprint);
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&b)
        .expect("artifact writes");

    for _ in 0..2 {
        let evidence = phlo_transform_engine::audited_lineage(
            dir.path(),
            Some(&state),
            "ci/a",
            "main",
            "aaa-head",
            "main-head",
            Some(&fingerprint),
        )
        .expect("evidence");
        // ci/a has no evidence — the ci/b file is reported as covering
        // another pair, not treated as ci/a's audit.
        assert_eq!(evidence.status, "stale");
        assert!(
            evidence
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("ci/b")),
            "{:?}",
            evidence.reason
        );
    }
    assert_eq!(
        state
            .evidence_for(EvidenceKind::LineageDiff, "ci/b")
            .unwrap()
            .len(),
        1,
        "the foreign-subject artifact must import once, not per read"
    );
}

/// The same single-slot masking protection on the branch-diff path: a
/// newer `branch_diff.json` for another candidate must not shadow this
/// candidate's store record — which, unlike lineage, drives the schema
/// and data_diff gates.
#[test]
fn a_newer_branch_diff_for_another_candidate_does_not_mask_the_store_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();

    // ci/a's audit exists only in the store.
    let mut a = bound_branch_report("ci/a", "main", "aaa-head", "main-head");
    a.finished_at = "2026-01-01T00:00:00Z".to_string();
    state
        .record_evidence(&EvidenceRecord {
            evidence_id: "a-rec".to_string(),
            kind: EvidenceKind::BranchDiff,
            subject: "ci/a".to_string(),
            target_ref: "main".to_string(),
            candidate_hash: a.candidate_hash.clone(),
            target_hash: a.base_hash.clone(),
            fingerprint: None,
            payload: serde_json::to_value(&a).expect("serialises"),
            run_id: None,
            created_at: a.finished_at.clone(),
        })
        .expect("store record");

    // A newer branch_diff.json for ci/b sits in the workspace.
    let mut b = bound_branch_report("ci/b", "main", "bbb-head", "main-head");
    b.finished_at = "2026-02-01T00:00:00Z".to_string();
    ArtifactWriter::for_workspace(dir.path())
        .write_branch_diff(&b)
        .expect("artifact writes");

    let evidence = phlo_transform_engine::audited_diff(
        dir.path(),
        Some(&state),
        "ci/a",
        "main",
        Some("aaa-head"),
        Some("main-head"),
    );
    assert!(
        evidence.diff_rejected.is_none(),
        "ci/a's store record was masked by ci/b's newer artifact: {:?}",
        evidence.diff_rejected
    );
    assert_eq!(evidence.diff_passed, Some(true));
    // The file's evidence imported under its own subject — ci/b's audit
    // is portable from here on.
    assert_eq!(
        state
            .evidence_for(EvidenceKind::BranchDiff, "ci/b")
            .unwrap()
            .len(),
        1
    );
}

/// The store keeps the newest record per (subject, target) pair, so one
/// candidate can hold evidence against several targets at once — the
/// multi-stage promotion flow. Selection must find the record for the
/// pair being promoted: a newer record for another target cannot shadow
/// it.
#[test]
fn a_newer_lineage_record_for_another_target_does_not_mask_the_pair() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();

    // ci/x audited against main, then release — both retained.
    let main_audit = bound_lineage_artifact("ci/x", "cand-head", "main", "main-head", &fingerprint);
    let mut release_audit =
        bound_lineage_artifact("ci/x", "cand-head", "release", "rel-head", &fingerprint);
    release_audit.created_at = Some("2026-02-01T00:00:00Z".to_string());
    state
        .record_evidence(&lineage_store_record(&main_audit, "main-rec"))
        .expect("store record");
    state
        .record_evidence(&lineage_store_record(&release_audit, "rel-rec"))
        .expect("store record");

    let evidence = phlo_transform_engine::audited_lineage(
        dir.path(),
        Some(&state),
        "ci/x",
        "main",
        "cand-head",
        "main-head",
        Some(&fingerprint),
    )
    .expect("evidence");
    assert_eq!(
        evidence.status, "current",
        "the ci/x -> main record was masked by the newer ci/x -> release record: {:?}",
        evidence.reason
    );
}

/// The same protection against the single-slot artifact: a
/// `lineage_diff.json` naming this candidate against a *different
/// target* is imported under its own pair and must not shadow the
/// store's valid record for the pair being promoted.
#[test]
fn a_newer_lineage_artifact_for_another_target_does_not_mask_the_store_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();

    // ci/x -> main's audit exists only in the store.
    let main_audit = bound_lineage_artifact("ci/x", "cand-head", "main", "main-head", &fingerprint);
    state
        .record_evidence(&lineage_store_record(&main_audit, "main-rec"))
        .expect("store record");

    // This workspace's lineage_diff.json is ci/x -> release — and newer.
    let mut release_audit =
        bound_lineage_artifact("ci/x", "cand-head", "release", "rel-head", &fingerprint);
    release_audit.created_at = Some("2026-02-01T00:00:00Z".to_string());
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&release_audit)
        .expect("artifact writes");

    let evidence = phlo_transform_engine::audited_lineage(
        dir.path(),
        Some(&state),
        "ci/x",
        "main",
        "cand-head",
        "main-head",
        Some(&fingerprint),
    )
    .expect("evidence");
    assert_eq!(
        evidence.status, "current",
        "the ci/x -> main record was masked by the newer ci/x -> release artifact: {:?}",
        evidence.reason
    );
    // The file still imported — under its own pair.
    assert_eq!(
        state
            .evidence_for(EvidenceKind::LineageDiff, "ci/x")
            .unwrap()
            .iter()
            .filter(|record| record.target_ref == "release")
            .count(),
        1
    );
}

/// The converse direction: a same-pair artifact newer than the store's
/// record *for the pair* still wins even when the candidate's newest
/// stored record belongs to another target — the freshness comparison is
/// per pair, not per candidate.
#[test]
fn a_same_pair_lineage_artifact_outranks_a_newer_other_target_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();

    // Store: an old ci/x -> main audit bound to a superseded candidate
    // commit, and a NEWER ci/x -> release audit.
    let old_main = bound_lineage_artifact("ci/x", "old-cand", "main", "main-head", &fingerprint);
    let mut release_audit =
        bound_lineage_artifact("ci/x", "cand-head", "release", "rel-head", &fingerprint);
    release_audit.created_at = Some("2026-03-01T00:00:00Z".to_string());
    state
        .record_evidence(&lineage_store_record(&old_main, "old-main-rec"))
        .expect("store record");
    state
        .record_evidence(&lineage_store_record(&release_audit, "rel-rec"))
        .expect("store record");

    // The workspace file is a ci/x -> main audit between the two —
    // fresher than the store's record *for this pair*.
    let mut file_audit =
        bound_lineage_artifact("ci/x", "cand-head", "main", "main-head", &fingerprint);
    file_audit.created_at = Some("2026-02-01T00:00:00Z".to_string());
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&file_audit)
        .expect("artifact writes");

    let evidence = phlo_transform_engine::audited_lineage(
        dir.path(),
        Some(&state),
        "ci/x",
        "main",
        "cand-head",
        "main-head",
        Some(&fingerprint),
    )
    .expect("evidence");
    // The file must win — the store's ci/x -> main record is bound to
    // `old-cand` and would read stale.
    assert_eq!(
        evidence.status, "current",
        "the fresher ci/x -> main artifact lost to an other-target record: {:?}",
        evidence.reason
    );
}

/// The same protection on the branch-diff path: a `branch_diff.json`
/// naming this candidate against a different target must not shadow the
/// store's valid record for the pair being promoted.
#[test]
fn a_newer_branch_diff_for_another_target_does_not_mask_the_store_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();

    // ci/x -> main's audit exists only in the store.
    let mut a = bound_branch_report("ci/x", "main", "cand-head", "main-head");
    a.finished_at = "2026-01-01T00:00:00Z".to_string();
    state
        .record_evidence(&branch_store_record(&a, "main-rec"))
        .expect("store record");

    // A newer branch_diff.json for ci/x -> release sits in the workspace.
    let mut b = bound_branch_report("ci/x", "release", "cand-head", "rel-head");
    b.finished_at = "2026-02-01T00:00:00Z".to_string();
    ArtifactWriter::for_workspace(dir.path())
        .write_branch_diff(&b)
        .expect("artifact writes");

    let evidence = phlo_transform_engine::audited_diff(
        dir.path(),
        Some(&state),
        "ci/x",
        "main",
        Some("cand-head"),
        Some("main-head"),
    );
    assert!(
        evidence.diff_rejected.is_none(),
        "the ci/x -> main record was masked by the newer ci/x -> release artifact: {:?}",
        evidence.diff_rejected
    );
    assert_eq!(evidence.diff_passed, Some(true));
    // The file still imported — under its own pair.
    assert_eq!(
        state
            .evidence_for(EvidenceKind::BranchDiff, "ci/x")
            .unwrap()
            .iter()
            .filter(|record| record.target_ref == "release")
            .count(),
        1
    );
}

/// And a same-pair `branch_diff.json` newer than the store's record for
/// the pair still wins when a newer record for another target tops the
/// candidate's list.
#[test]
fn a_same_pair_branch_diff_outranks_a_newer_other_target_record() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();

    // Store: an old ci/x -> main audit bound to a superseded candidate
    // commit, and a NEWER ci/x -> release audit.
    let mut old_main = bound_branch_report("ci/x", "main", "old-cand", "main-head");
    old_main.finished_at = "2026-01-01T00:00:00Z".to_string();
    let mut release = bound_branch_report("ci/x", "release", "cand-head", "rel-head");
    release.finished_at = "2026-03-01T00:00:00Z".to_string();
    state
        .record_evidence(&branch_store_record(&old_main, "old-main-rec"))
        .expect("store record");
    state
        .record_evidence(&branch_store_record(&release, "rel-rec"))
        .expect("store record");

    // The workspace file is a ci/x -> main audit between the two.
    let mut file_report = bound_branch_report("ci/x", "main", "cand-head", "main-head");
    file_report.finished_at = "2026-02-01T00:00:00Z".to_string();
    ArtifactWriter::for_workspace(dir.path())
        .write_branch_diff(&file_report)
        .expect("artifact writes");

    let evidence = phlo_transform_engine::audited_diff(
        dir.path(),
        Some(&state),
        "ci/x",
        "main",
        Some("cand-head"),
        Some("main-head"),
    );
    // The file must win — the store's ci/x -> main record is bound to
    // `old-cand` and would read stale.
    assert!(
        evidence.diff_rejected.is_none(),
        "the fresher ci/x -> main artifact lost to an other-target record: {:?}",
        evidence.diff_rejected
    );
    assert_eq!(evidence.diff_passed, Some(true));
}

/// A store record whose subject column says `ci/x` but whose payload
/// decodes to a binding for `ci/y` is contradictory evidence — resolution
/// fails closed rather than audit another candidate's binding.
#[test]
fn environment_evidence_with_a_mismatched_payload_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    state
        .record_evidence(&EvidenceRecord {
            evidence_id: "planted".to_string(),
            kind: EvidenceKind::Environment,
            subject: "ci/x".to_string(),
            target_ref: "main".to_string(),
            candidate_hash: Some("bbb".to_string()),
            target_hash: Some("aaa".to_string()),
            fingerprint: None,
            payload: serde_json::to_value(evidence_setup("ci/y", "cat_y")).expect("serialises"),
            run_id: None,
            created_at: "2026-01-01T00:00:00Z".to_string(),
        })
        .expect("record");

    let error = read_environment_for(dir.path(), Some(&state), "ci/x")
        .expect_err("a payload naming another candidate is contradictory evidence");
    assert!(error.to_string().contains("ci/y"), "{error}");
}

/// A candidate re-provisioned from a different base keeps a record per
/// (subject, target) pair, but only its newest is the live binding — the
/// superseded record must not keep claiming its catalog for other
/// candidates' claim checks.
#[test]
fn environment_artifacts_reports_only_the_live_binding_per_candidate() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let record = |id: &str, setup: &EnvironmentSetup, target: &str, at: &str| EvidenceRecord {
        evidence_id: id.to_string(),
        kind: EvidenceKind::Environment,
        subject: setup.candidate.name.clone(),
        target_ref: target.to_string(),
        candidate_hash: Some(setup.candidate.hash.clone()),
        target_hash: None,
        fingerprint: None,
        payload: serde_json::to_value(setup).expect("serialises"),
        run_id: None,
        created_at: at.to_string(),
    };

    // ci/x provisioned before it had recorded provenance (target_ref ""),
    // then re-provisioned from `main` — the second binding supersedes.
    let mut old = evidence_setup("ci/x", "cat_old");
    old.created_from = None;
    state
        .record_evidence(&record("old", &old, "", "2026-01-01T00:00:00Z"))
        .expect("old record");
    state
        .record_evidence(&record(
            "new",
            &evidence_setup("ci/x", "cat_new"),
            "main",
            "2026-02-01T00:00:00Z",
        ))
        .expect("new record");
    // Another candidate legitimately claims the abandoned catalog.
    state
        .record_evidence(&record(
            "other",
            &evidence_setup("ci/y", "cat_old"),
            "main",
            "2026-02-02T00:00:00Z",
        ))
        .expect("other record");

    let setups = environment_artifacts(dir.path(), Some(&state)).expect("bindings");
    let for_x: Vec<_> = setups
        .iter()
        .filter(|setup| setup.candidate.name == "ci/x")
        .collect();
    assert_eq!(for_x.len(), 1, "only ci/x's live binding reports");
    assert_eq!(for_x[0].catalog, "cat_new");
    assert!(
        setups
            .iter()
            .any(|setup| setup.candidate.name == "ci/y" && setup.catalog == "cat_old"),
        "the abandoned catalog is free for another candidate to claim"
    );
}

/// A pre-timestamp lineage artifact (`created_at` absent) is recorded at
/// import time, so the (target, created_at) dedup key can never re-match —
/// the payload equality check is what keeps repeated audits to one row.
#[test]
fn a_lineage_artifact_without_created_at_imports_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = SqliteStateStore::in_memory().unwrap();
    let compilation = project_with_tests();
    let fingerprint = compilation.lineage.fingerprint();
    let mut b = bound_lineage_artifact("ci/b", "bbb-head", "main", "main-head", &fingerprint);
    b.created_at = None;
    ArtifactWriter::for_workspace(dir.path())
        .write_lineage_diff(&b)
        .expect("artifact writes");

    for _ in 0..2 {
        phlo_transform_engine::audited_lineage(
            dir.path(),
            Some(&state),
            "ci/a",
            "main",
            "aaa-head",
            "main-head",
            Some(&fingerprint),
        )
        .expect("evidence");
    }
    assert_eq!(
        state
            .evidence_for(EvidenceKind::LineageDiff, "ci/b")
            .unwrap()
            .len(),
        1,
        "a timestampless artifact imports once, not once per audit"
    );
}

async fn plan_with(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    options: &PlanOptions,
) -> Result<phlo_transform_engine::Plan, phlo_transform_engine::EngineError> {
    Planner::new(adapter, Some(state))
        .plan(
            compilation,
            &Selection::all(compilation),
            Some("dev".to_string()),
            options,
        )
        .await
}

async fn apply_plan(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    plan: &phlo_transform_engine::Plan,
) -> phlo_transform_engine::RunResult {
    Runner::new(adapter, Some(state))
        .apply(
            compilation,
            plan,
            &RunOptions {
                environment: Some("dev".to_string()),
                run_tests: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

fn partitioned_events() -> Compilation {
    compile_models(vec![incremental_with(
        "select 1 as id, DATE '2026-09-10' as d \
         union all select 2, DATE '2026-09-11'",
        IncrementalStrategy::Partition {
            columns: vec!["d".to_string()],
        },
    )])
}

fn partition_options(value: &str) -> PlanOptions {
    PlanOptions {
        partition: Some(value.to_string()),
        ..PlanOptions::default()
    }
}

#[tokio::test]
async fn partition_run_replaces_only_the_requested_partition() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = partitioned_events();
    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    adapter.write_sqls.lock().unwrap().clear();

    // Unchanged state would skip the model; a partition run rebuilds it.
    let plan = plan_with(
        adapter.clone(),
        state.clone(),
        &compilation,
        &partition_options("2026-09-11"),
    )
    .await
    .unwrap();
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build);
    assert_eq!(model.partition.as_ref().unwrap().value, "2026-09-11");
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind.code() == "partition_run"));

    let result = apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
    assert_eq!(result.status, ExecutionStatus::Passed);
    assert_eq!(adapter.replaced_partitions.lock().unwrap().len(), 1);
    let sqls = adapter.write_sqls.lock().unwrap();
    assert_eq!(sqls.len(), 1);
    assert!(
        sqls[0].ends_with("WHERE CAST(\"d\" AS DATE) = DATE '2026-09-11'"),
        "{}",
        sqls[0]
    );
}

#[tokio::test]
async fn partition_run_creates_a_missing_table_with_that_partition() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = partitioned_events();
    let plan = plan_with(
        adapter.clone(),
        state.clone(),
        &compilation,
        &partition_options("2026-09-10"),
    )
    .await
    .unwrap();
    apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
    assert!(adapter.replaced_partitions.lock().unwrap().is_empty());
    let sqls = adapter.write_sqls.lock().unwrap();
    assert!(sqls[0].contains("DATE '2026-09-10'"), "{}", sqls[0]);
}

#[tokio::test]
async fn partition_run_refuses_models_without_one_partition_column() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = compile_models(vec![incremental_model("select 1 as id", "id")]);
    let error = plan_with(
        adapter,
        state,
        &compilation,
        &partition_options("2026-09-10"),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("cannot run one partition"), "{error}");
}

#[tokio::test]
async fn partition_run_refuses_a_table_that_needs_a_rebuild() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    // Built as a key model, then switched to partitions: the table must be
    // rebuilt, which a one-partition run must not do.
    let keyed = compile_models(vec![incremental_with(
        "select 1 as id, DATE '2026-09-10' as d",
        IncrementalStrategy::Key {
            columns: vec!["id".to_string()],
        },
    )]);
    run_once(adapter.clone(), state.clone(), &keyed, "dev").await;
    let error = plan_with(
        adapter,
        state,
        &partitioned_events(),
        &partition_options("2026-09-10"),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("--full-refresh"), "{error}");
}

#[tokio::test]
async fn partition_values_must_be_iso_dates() {
    for bad in ["2026-02-30", "2026-9-01", "2026-09-01' OR 1=1 --", ""] {
        let options = partition_options(bad);
        assert!(options.validate().is_err(), "{bad}");
    }
    assert!(partition_options("2024-02-29").validate().is_ok());
    let both = PlanOptions {
        full_refresh: true,
        ..partition_options("2024-02-29")
    };
    assert!(both.validate().is_err());
}

#[tokio::test]
async fn full_refresh_replaces_an_incremental_table() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = partitioned_events();
    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    adapter.write_sqls.lock().unwrap().clear();

    let options = PlanOptions {
        full_refresh: true,
        ..PlanOptions::default()
    };
    let plan = plan_with(adapter.clone(), state.clone(), &compilation, &options)
        .await
        .unwrap();
    let model = &plan.models[0];
    assert_eq!(model.action, PlanAction::Build);
    assert!(model.full_rebuild);
    assert!(model
        .reasons
        .iter()
        .any(|reason| reason.kind.code() == "full_refresh"));
    apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
    // A full refresh recreates the table; it never replaces partitions.
    assert!(adapter.replaced_partitions.lock().unwrap().is_empty());
    assert_eq!(adapter.write_sqls.lock().unwrap().len(), 1);
}

/// `events` one partition at a time, and `total` that reads it.
fn events_and_total() -> Compilation {
    let mut models = vec![model(
        "assay.total",
        "select count(*) as n from assay.events",
    )];
    models[0].config.materialization = Materialization::Table;
    models.push(incremental_with(
        "select 1 as id, DATE '2026-09-10' as d",
        IncrementalStrategy::Partition {
            columns: vec!["d".to_string()],
        },
    ));
    compile_models(models)
}

async fn plan_of(
    adapter: &Arc<FakeAdapter>,
    state: &Arc<SqliteStateStore>,
    compilation: &Compilation,
    model: &str,
    options: &PlanOptions,
) -> Plan {
    let selection = Selection::of(compilation, &[ModelId::parse(model).unwrap()]);
    Planner::new(adapter.clone(), Some(state.clone()))
        .plan(compilation, &selection, Some("dev".to_string()), options)
        .await
        .unwrap()
}

fn actions(plan: &Plan) -> Vec<(&str, PlanAction)> {
    plan.models
        .iter()
        .map(|model| (model.id.as_str(), model.action))
        .collect()
}

#[tokio::test]
async fn a_partition_run_does_not_make_the_other_partitions_current() {
    use PlanAction::{Build, Skip};
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = events_and_total();
    let default = PlanOptions::default();
    let one_day = partition_options("2026-09-10");

    let plan = plan_of(&adapter, &state, &compilation, "assay.events", &one_day).await;
    apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;

    // Asked for, the whole table is built; needed by another model, it stays as it is.
    let plan = plan_of(&adapter, &state, &compilation, "assay.events", &default).await;
    assert_eq!(actions(&plan), [("assay.events", Build)]);
    assert!(!plan.models[0].full_rebuild);
    let plan = plan_of(&adapter, &state, &compilation, "assay.total", &default).await;
    assert_eq!(
        actions(&plan),
        [("assay.events", Skip), ("assay.total", Build)]
    );

    // Once whole, one more partition at the same version leaves it whole.
    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    let plan = plan_of(&adapter, &state, &compilation, "assay.events", &one_day).await;
    apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
    let plan = plan_of(&adapter, &state, &compilation, "assay.events", &default).await;
    assert_eq!(actions(&plan), [("assay.events", Skip)]);
}

#[tokio::test]
async fn a_model_is_built_when_its_upstream_was_written_after_it() {
    use PlanAction::{Build, Skip};
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = events_and_total();
    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    let default = PlanOptions::default();
    let plan = plan_of(&adapter, &state, &compilation, "assay.total", &default).await;
    assert_eq!(
        actions(&plan),
        [("assay.events", Skip), ("assay.total", Skip)]
    );

    for options in [
        partition_options("2026-09-10"),
        PlanOptions {
            full_refresh: true,
            ..PlanOptions::default()
        },
    ] {
        let plan = plan_of(&adapter, &state, &compilation, "assay.events", &options).await;
        apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
        let plan = plan_of(&adapter, &state, &compilation, "assay.total", &default).await;
        assert_eq!(
            actions(&plan),
            [("assay.events", Skip), ("assay.total", Build)],
            "{options:?}"
        );
        apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
        let plan = plan_of(&adapter, &state, &compilation, "assay.total", &default).await;
        assert_eq!(plan.models[1].action, Skip);
    }
}

#[tokio::test]
async fn a_source_without_a_state_is_read_again() {
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_source_state("raw.seen", "snap-1");
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let mut inlined = model("assay.inlined", "select * from raw.unseen");
    inlined.config.materialization = Materialization::Ephemeral;
    let project = SemanticProject::in_memory(vec![
        inlined,
        model("assay.a", "select * from raw.seen"),
        model("assay.b", "select * from assay.inlined"),
        model("assay.c", "select * from read_csv('c.csv')"),
    ]);
    let base = compile(&project);
    let states =
        collect_source_states(adapter.as_ref(), &base.sources(), &[], None, Some("main")).await;
    let compilation = compile_with_options(&project, &EmptySchemaProvider, &states);
    run_once(adapter.clone(), state.clone(), &compilation, "dev").await;
    let plan = Planner::new(adapter, Some(state))
        .plan(
            &compilation,
            &Selection::all(&compilation),
            Some("dev".to_string()),
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        actions(&plan),
        [
            ("assay.a", PlanAction::Skip),
            ("assay.c", PlanAction::Build),
            ("assay.b", PlanAction::Build)
        ]
    );
}

#[tokio::test]
async fn a_new_column_rebuilds_an_incremental_table() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let build = |sql: &str| compile_models(vec![incremental_model(sql, "id")]);
    run_once(
        adapter.clone(),
        state.clone(),
        &build("select 1 as id"),
        "dev",
    )
    .await;
    // The engine spells the name in its own way; that is not a new column.
    adapter.set_columns(vec![ColumnInfo {
        name: "ID".to_string(),
        data_type: "integer".to_string(),
        nullable: true,
    }]);
    let default = PlanOptions::default();
    let same = build("select 2 as id");
    let plan = plan_of(&adapter, &state, &same, "assay.events", &default).await;
    assert!(!plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    let wider = build("select 1 as id, 'x' as name");
    let plan = plan_of(&adapter, &state, &wider, "assay.events", &default).await;
    assert!(plan.models[0].full_rebuild, "{:?}", plan.models[0]);
    assert!(plan.models[0]
        .reasons
        .iter()
        .any(|reason| reason.detail.contains("added name")));
}

#[tokio::test]
async fn a_retry_asks_for_what_the_failed_run_asked_for() {
    let adapter = Arc::new(FakeAdapter::default());
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let compilation = events_and_total();
    let one_day = partition_options("2026-09-10");
    let plan = plan_of(&adapter, &state, &compilation, "assay.events", &one_day).await;
    adapter.fail_with("assay.events", AdapterError::new("FAKE001", "boom"));
    let failed = apply_plan(adapter.clone(), state.clone(), &compilation, &plan).await;
    assert_eq!(failed.status, ExecutionStatus::Failed);
    adapter.heal("assay.events");
    adapter.write_sqls.lock().unwrap().clear();

    let options = RunOptions {
        environment: Some("dev".to_string()),
        ..Default::default()
    };
    let retried = Runner::new(adapter.clone(), Some(state))
        .retry_failed(&compilation, &failed.run_id, &options)
        .await
        .unwrap();
    assert_eq!(retried.status, ExecutionStatus::Passed);
    let sqls = adapter.write_sqls.lock().unwrap();
    assert!(sqls[0].contains("= DATE '2026-09-10'"), "{sqls:?}");
}

fn test(name: &str, sql: &str) -> SemanticTest {
    SemanticTest {
        id: TestId::new(name),
        sql: sql.to_string(),
        origin: ModelOrigin::in_memory(),
    }
}

/// Plan and run every model with its tests.
async fn run_with_tests(
    adapter: Arc<FakeAdapter>,
    state: Arc<SqliteStateStore>,
    compilation: &Compilation,
    environment: &str,
) -> RunResult {
    let environment = Some(environment.to_string());
    let plan = plan_all_with_state(
        compilation,
        adapter.clone(),
        state.clone(),
        environment.clone(),
    )
    .await;
    let options = RunOptions {
        environment,
        ..RunOptions::default()
    };
    Runner::new(adapter, Some(state))
        .apply(compilation, &plan, &options)
        .await
        .unwrap()
}

fn status_of(result: &RunResult, name: &str) -> ExecutionStatus {
    model_result(result, name).status
}

/// Rows found by a `-- @warn` test are reported and stop nothing.
#[tokio::test]
async fn a_warning_test_does_not_fail_the_run() {
    let mut project = SemanticProject::in_memory(vec![
        model("gold.a", "select * from external.t"),
        model("gold.b", "select * from gold.a"),
    ]);
    project.tests = vec![
        test("of_a", "-- @warn\nselect * from gold.a where x < 0"),
        test(
            "of_source",
            "-- @warn\nselect * from external.t where x < 0",
        ),
    ];
    let compilation = compile(&project);
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(2);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let result = run_with_tests(adapter, state.clone(), &compilation, "dev").await;

    assert_eq!(result.status, ExecutionStatus::Passed);
    assert_eq!(status_of(&result, "gold.b"), ExecutionStatus::Passed);
    assert_eq!(result.counts.warned, 2);
    assert_eq!(result.counts.failed, 0);
    for test in &result.tests {
        assert_eq!(test.status, ExecutionStatus::Warned);
        assert_eq!(
            test.failure.as_ref().unwrap().message,
            "test returned 2 row(s)"
        );
        assert!(test.sql.is_some());
    }
    let recorded = state.test_runs(&result.run_id).unwrap();
    assert!(recorded
        .iter()
        .all(|record| record.status == ExecutionStatus::Warned));
}

/// A test over sources runs with the models that read them, before them.
#[tokio::test]
async fn a_failed_source_test_blocks_the_models_that_read_the_source() {
    let mut shared = model("gold.shared", "select * from external.t");
    shared.config.materialization = Materialization::Ephemeral;
    let mut project = SemanticProject::in_memory(vec![
        shared,
        model("gold.a", "select * from gold.shared"),
        model("gold.b", "select * from gold.a"),
        model("gold.other", "select * from external.u"),
    ]);
    project.tests = vec![test("of_source", "select * from external.t where x < 0")];
    let compilation = compile(&project);
    assert!(compilation.is_ok(), "{:?}", compilation.diagnostics);
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(1);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());

    let result = run_with_tests(adapter.clone(), state.clone(), &compilation, "dev").await;
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert_eq!(status_of(&result, "gold.a"), ExecutionStatus::Blocked);
    assert_eq!(status_of(&result, "gold.b"), ExecutionStatus::Blocked);
    assert_eq!(status_of(&result, "gold.other"), ExecutionStatus::Passed);
    let reason = &model_result(&result, "gold.a").failure.as_ref().unwrap();
    assert!(
        reason.message.contains("of_source") && reason.message.contains("1 row"),
        "{}",
        reason.message
    );

    // Models that read other sources do not wait for it.
    let ids = [ModelId::parse("gold.other").unwrap()];
    let plan = Planner::new(adapter.clone(), None)
        .plan(
            &compilation,
            &Selection::of(&compilation, &ids),
            None,
            &PlanOptions::default(),
        )
        .await
        .unwrap();
    assert!(plan.tests.is_empty());

    adapter.set_test_rows(0);
    let options = RunOptions {
        environment: Some("dev".to_string()),
        ..RunOptions::default()
    };
    let retry = Runner::new(adapter, Some(state))
        .retry_failed(&compilation, &result.run_id, &options)
        .await
        .unwrap();
    assert_eq!(retry.status, ExecutionStatus::Passed);
    assert_eq!(status_of(&retry, "gold.b"), ExecutionStatus::Passed);
    assert_eq!(retry.tests.len(), 1);
}

/// A failed source test that no model waits for is retried by itself.
#[tokio::test]
async fn a_source_test_without_a_reader_can_be_retried() {
    let mut project = SemanticProject::in_memory(vec![model("gold.a", "select 1 as id")]);
    project.tests = vec![test("of_source", "select * from external.t where x < 0")];
    let compilation = compile(&project);
    let adapter = Arc::new(FakeAdapter::default());
    adapter.set_test_rows(1);
    let state = Arc::new(SqliteStateStore::in_memory().unwrap());
    let result = run_with_tests(adapter.clone(), state.clone(), &compilation, "dev").await;
    assert_eq!(result.status, ExecutionStatus::Failed);

    adapter.set_test_rows(0);
    let options = RunOptions {
        environment: Some("dev".to_string()),
        ..RunOptions::default()
    };
    let retry = Runner::new(adapter, Some(state))
        .retry_failed(&compilation, &result.run_id, &options)
        .await
        .unwrap();
    assert_eq!(retry.status, ExecutionStatus::Passed);
    assert_eq!(retry.tests.len(), 1);
}

/// One model that does not compile stops only a run that needs it.
#[tokio::test]
async fn a_broken_model_stops_only_the_runs_that_need_it() {
    let project = SemanticProject::in_memory(vec![
        model("gold.good", "select * from external.t"),
        model("gold.bad", "selec * from external.t"),
        model("gold.on_bad", "select * from gold.bad"),
    ]);
    let compilation = compile(&project);
    let adapter = Arc::new(FakeAdapter::default());
    let runner = Runner::new(adapter.clone(), None);
    let plan_of = |name: &str| {
        let selection = Selection::of(&compilation, &[ModelId::parse(name).unwrap()]);
        let planner = Planner::new(adapter.clone(), None);
        let compilation = compilation.clone();
        async move {
            planner
                .plan(&compilation, &selection, None, &PlanOptions::default())
                .await
                .unwrap()
        }
    };

    let result = runner
        .apply(
            &compilation,
            &plan_of("gold.good").await,
            &RunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.status, ExecutionStatus::Passed);
    let warnings = result.warnings.join("\n");
    assert!(
        warnings.contains("gold.bad cannot be built") && warnings.contains("gold.on_bad"),
        "{warnings}"
    );

    let all = plan_all(&compilation, adapter.clone()).await;
    for plan in [plan_of("gold.on_bad").await, all] {
        assert!(plan.blocked);
        let error = runner
            .apply(&compilation, &plan, &RunOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("could not parse"), "{error}");
    }
}

#[tokio::test]
async fn a_test_that_cannot_run_fails_and_the_models_are_built() {
    let mut project = SemanticProject::in_memory(vec![
        model("gold.orders", "select * from external.t"),
        model("gold.other", "select * from external.t"),
    ]);
    project.tests = vec![SemanticTest {
        id: TestId::new("typo"),
        sql: "selec * from gold.orders".to_string(),
        origin: ModelOrigin::in_memory(),
    }];
    let compilation = compile(&project);
    let adapter = Arc::new(FakeAdapter::default());
    let runner = Runner::new(adapter.clone(), None);

    let plan = plan_all(&compilation, adapter.clone()).await;
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert!(result
        .models
        .iter()
        .all(|model| model.status == ExecutionStatus::Passed));
    let failure = result.tests[0].failure.as_ref().unwrap();
    assert!(failure.message.contains("could not parse"), "{failure:?}");

    let alone = Selection::of(&compilation, &[ModelId::parse("gold.other").unwrap()]);
    let plan = Planner::new(adapter.clone(), None)
        .plan(&compilation, &alone, None, &PlanOptions::default())
        .await
        .unwrap();
    let result = runner
        .apply(&compilation, &plan, &RunOptions::default())
        .await
        .unwrap();
    assert_eq!(result.status, ExecutionStatus::Passed);
    assert!(result.warnings.join("\n").contains("test typo cannot run"));

    let outcomes = phlo_transform_engine::execute_tests(
        adapter.as_ref(),
        &compilation,
        None,
        &Default::default(),
    )
    .await;
    assert_eq!(outcomes[0].status, ExecutionStatus::Failed);
}
