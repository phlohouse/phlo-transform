//! Compiled workspace output.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use phlo_transform_sql::Materialization;

use crate::diagnostics::{Diagnostic, Severity};
use crate::graph::{Dependency, TransformGraph};
use crate::identity::{ModelId, Namespace, SourceId};
use crate::model::{ModelConfig, ModelOrigin, Relation, TestId, TransformRoot, WorkspaceDefaults};

/// A fully resolved model.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledModel {
    pub id: ModelId,
    /// Physical namespace used for relative resolution.
    pub namespace: Namespace,
    /// Namespace-relative physical path.
    pub path: Vec<String>,
    pub origin: ModelOrigin,
    pub sql: String,
    /// Owning workflow, when the model lives in a workflow transform root.
    pub workflow: Option<String>,
    /// Effective configuration after precedence resolution.
    pub config: ModelConfig,
    /// Physical target relation.
    pub target: Relation,
    /// SQL with workspace relations rewritten to physical targets.
    pub compiled_sql: String,
    /// Inferred output schema, when analysis succeeded.
    pub schema: crate::semantic::ModelSchema,
    /// Explicit compiler limitations encountered while analysing this model.
    pub limitations: Vec<String>,
    /// Logical assertions derived from directives/contracts.
    pub assertions: Vec<crate::semantic::Assertion>,
    /// Explicit contract, when declared.
    pub contract: Option<crate::semantic::ModelContract>,
    /// Content-addressed desired version.
    pub version: crate::version::ModelVersion,
    /// The named inputs behind `version`, kept so plans and `explain` can say
    /// which dependency or source changed rather than just that one did.
    pub version_detail: crate::version::VersionDetail,
    /// Pinned identity from `-- @id`, when present and valid.
    pub pinned_id: Option<ModelId>,
    /// Resolved dependencies, sorted and deduplicated.
    pub dependencies: Vec<Dependency>,
}

impl CompiledModel {
    /// The workspace-relative path, if file-backed.
    pub fn path_display(&self) -> Option<String> {
        self.origin
            .path
            .as_ref()
            .map(|path| path.to_string_lossy().replace('\\', "/"))
    }

    pub fn model_dependencies(&self) -> impl Iterator<Item = &ModelId> {
        self.dependencies
            .iter()
            .filter_map(|dependency| match dependency {
                Dependency::Model(id) => Some(id),
                Dependency::Source(_) => None,
            })
    }

    pub fn source_dependencies(&self) -> impl Iterator<Item = &SourceId> {
        self.dependencies
            .iter()
            .filter_map(|dependency| match dependency {
                Dependency::Source(id) => Some(id),
                Dependency::Model(_) => None,
            })
    }
}

/// A discovered CSV seed carried through compilation. The `schema` holds the
/// configured schema when known (`[seed.*]`/`[seeds]`/workspace default);
/// otherwise the adapter default applies at load time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledSeed {
    pub name: String,
    /// Workspace-relative CSV path.
    pub path: PathBuf,
    pub schema: Option<String>,
    pub content_hash: String,
    pub columns: Vec<String>,
}

impl CompiledSeed {
    /// The physical relation the seed loads into under the resolved schema
    /// (callers supply the adapter's default schema as the fallback).
    pub fn relation(&self, catalog: Option<&str>, fallback_schema: &str) -> Relation {
        Relation {
            catalog: catalog.map(str::to_string),
            schema: self
                .schema
                .clone()
                .unwrap_or_else(|| fallback_schema.to_string()),
            table: self.name.clone(),
        }
    }
}

/// A fully resolved custom test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledTest {
    pub id: TestId,
    pub origin: ModelOrigin,
    pub sql: String,
    /// SQL with workspace relations rewritten to physical targets.
    pub compiled_sql: String,
    /// Workspace models the test reads.
    pub targets: Vec<ModelId>,
    /// External relations the test reads.
    pub sources: Vec<SourceId>,
    /// True when the test was generated from assertions/contracts.
    pub generated: bool,
    /// Rows that break the test are a warning (`-- @warn`).
    pub warns: bool,
    /// Why the test cannot run as it is written. `targets` are then the models
    /// that its text names.
    pub problem: Option<String>,
}

impl CompiledTest {
    /// Whether the test reads no model, only what models are built from.
    pub fn reads_only_sources(&self) -> bool {
        self.targets.is_empty()
    }

    pub fn path_display(&self) -> Option<String> {
        self.origin
            .path
            .as_ref()
            .map(|path| path.to_string_lossy().replace('\\', "/"))
    }
}

/// The result of compiling a semantic project.
///
/// Compilation is best-effort: even when diagnostics are present the compiler
/// returns the models and graph it was able to construct, so `list` and
/// `inspect` remain useful. `is_ok` is the single source of truth for whether
/// `check` should fail.
#[derive(Clone, Debug)]
pub struct Compilation {
    pub workspace_root: Option<PathBuf>,
    pub roots: Vec<TransformRoot>,
    pub models: Vec<CompiledModel>,
    pub tests: Vec<CompiledTest>,
    /// Discovered CSV seeds, resolved through the workspace schema defaults.
    pub seeds: Vec<CompiledSeed>,
    /// The workspace defaults that physical targeting used.
    pub defaults: WorkspaceDefaults,
    pub graph: TransformGraph,
    /// The canonical lineage graph. It is populated once analysis has run —
    /// a `Compilation` built before analysis (or for a cyclic project)
    /// carries an empty graph.
    pub lineage: crate::lineage::LineageGraph,
    pub diagnostics: Vec<Diagnostic>,
    /// The models that cannot be built as they are written, and why.
    pub broken: BTreeMap<ModelId, String>,
    index: BTreeMap<ModelId, usize>,
    test_index: BTreeMap<TestId, usize>,
}

impl Compilation {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        workspace_root: Option<PathBuf>,
        roots: Vec<TransformRoot>,
        models: Vec<CompiledModel>,
        tests: Vec<CompiledTest>,
        seeds: Vec<CompiledSeed>,
        defaults: WorkspaceDefaults,
        diagnostics: Vec<Diagnostic>,
    ) -> Self {
        let index = models
            .iter()
            .enumerate()
            .map(|(position, model)| (model.id.clone(), position))
            .collect();
        let test_index = tests
            .iter()
            .enumerate()
            .map(|(position, test)| (test.id.clone(), position))
            .collect();
        let graph = TransformGraph::build(&models);
        Self {
            workspace_root,
            roots,
            models,
            tests,
            seeds,
            defaults,
            graph,
            lineage: crate::lineage::LineageGraph::default(),
            diagnostics,
            broken: BTreeMap::new(),
            index,
            test_index,
        }
    }

    /// True when no error-severity diagnostics were produced.
    pub fn is_ok(&self) -> bool {
        !self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity == Severity::Error)
    }

    pub fn errors(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity == Severity::Error)
    }

    /// Errors that are not one model's or one test's own. Nothing can be built
    /// with one of these.
    pub fn workspace_errors(&self) -> impl Iterator<Item = &Diagnostic> {
        self.errors()
            .filter(|diagnostic| diagnostic.is_of_workspace())
    }

    /// The models that build on a broken one, without the broken ones.
    pub fn held_back(&self) -> BTreeSet<ModelId> {
        let mut held = BTreeSet::new();
        let mut waiting: Vec<ModelId> = self.broken.keys().cloned().collect();
        while let Some(id) = waiting.pop() {
            for reader in self.dependents(&id) {
                if !self.broken.contains_key(&reader) && held.insert(reader.clone()) {
                    waiting.push(reader);
                }
            }
        }
        held
    }

    /// A model and the ephemeral models that its SQL includes.
    pub fn inlined(&self, id: &ModelId) -> Vec<&CompiledModel> {
        let mut found: Vec<&CompiledModel> = self.model(id).into_iter().collect();
        let mut next = 0;
        while let Some(model) = found.get(next).copied() {
            next += 1;
            for dependency in model.model_dependencies() {
                match self.model(dependency) {
                    Some(read)
                        if read.config.materialization == Materialization::Ephemeral
                            && !found.iter().any(|known| known.id == read.id) =>
                    {
                        found.push(read)
                    }
                    _ => {}
                }
            }
        }
        found
    }

    /// The sources that a model reads, itself or in an ephemeral model.
    pub fn sources_read(&self, id: &ModelId) -> BTreeSet<&SourceId> {
        self.inlined(id)
            .into_iter()
            .flat_map(CompiledModel::source_dependencies)
            .collect()
    }

    /// The tests that go with `models`: those that read only models among them,
    /// and those that read only sources, one of which one of `models` reads.
    /// With every model that is every test.
    pub fn tests_with(&self, models: &BTreeSet<ModelId>) -> Vec<&CompiledTest> {
        let every = self.models.iter().all(|model| models.contains(&model.id));
        let read: BTreeSet<&SourceId> =
            models.iter().flat_map(|id| self.sources_read(id)).collect();
        self.tests
            .iter()
            .filter(|test| match test.reads_only_sources() {
                true => every || test.sources.iter().any(|source| read.contains(source)),
                false => test.targets.iter().all(|target| models.contains(target)),
            })
            .collect()
    }

    pub fn model(&self, id: &ModelId) -> Option<&CompiledModel> {
        self.index.get(id).map(|position| &self.models[*position])
    }

    /// Position of a model in `self.models`, for in-place updates.
    pub(crate) fn model_position(&self, id: &ModelId) -> Option<usize> {
        self.index.get(id).copied()
    }

    /// Look a model up by dotted name or `model://` URI.
    pub fn model_by_name(&self, name: &str) -> Option<&CompiledModel> {
        let id = ModelId::parse(name).ok()?;
        self.model(&id)
    }

    pub fn test(&self, id: &TestId) -> Option<&CompiledTest> {
        self.test_index
            .get(id)
            .map(|position| &self.tests[*position])
    }

    /// Append generated tests and rebuild the test index.
    pub(crate) fn add_generated_tests(&mut self, generated: Vec<CompiledTest>) {
        if generated.is_empty() {
            return;
        }
        self.tests.extend(generated);
        self.tests.sort_by(|left, right| left.id.cmp(&right.id));
        self.test_index = self
            .tests
            .iter()
            .enumerate()
            .map(|(position, test)| (test.id.clone(), position))
            .collect();
    }

    /// Tests that read the given model.
    pub fn tests_for(&self, model: &ModelId) -> Vec<&CompiledTest> {
        self.tests
            .iter()
            .filter(|test| test.targets.iter().any(|target| target == model))
            .collect()
    }

    pub fn sources(&self) -> Vec<SourceId> {
        self.graph.source_ids()
    }

    /// Every model, dependencies first. Models that a cycle leaves without an
    /// order come last, by name.
    pub fn build_order(&self) -> Vec<ModelId> {
        let mut order = self.graph.order_outside_cycles();
        let placed: BTreeSet<ModelId> = order.iter().cloned().collect();
        let left = self.graph.model_ids().into_iter();
        order.extend(left.filter(|id| !placed.contains(id)));
        order
    }

    pub fn dependencies(&self, id: &ModelId) -> Vec<Dependency> {
        self.graph.dependencies(id)
    }

    pub fn dependents(&self, id: &ModelId) -> Vec<ModelId> {
        self.graph.dependents(id)
    }
}
