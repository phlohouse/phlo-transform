//! Content-addressed model versions.
//!
//! Identity is derived from semantics, not raw file text: the canonical SQL
//! AST, the semantic parts of configuration, contracts, dependency versions,
//! source state and compiler semantics. Formatting and comment-only changes do
//! not alter the version.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::identity::{ModelId, SourceId};

/// Bumped only when compiler/materialisation semantics could change outputs.
///
/// History: 2 — under a configured catalog, external sources compile to
/// `<catalog>.schema.relation` instead of resolving through the session
/// catalog. The rewrite acts on the emitted SQL, not the versioned
/// canonical AST, so without a bump a version recorded by a pre-change
/// build would still compare equal and the fix would never take effect.
///
/// 3 — the target version input drops the catalog binding: it is now
/// `schema.table|materialization`. A catalog is *where* an environment
/// materialises the model — a deployment binding — not part of what the
/// model computes. Binding it into the version made the same logical model
/// hash differently per environment, which made cross-environment reuse
/// (a Nessie candidate adopting a `main` materialisation) unreachable in
/// principle and made branch diffs report identical content as changed.
/// Whether a record's physical location is the one this environment sees
/// is decided by target/identity comparison at plan and run time, not by
/// the version hash.
pub const COMPILER_SEMANTICS_VERSION: u32 = 3;

/// Component hashes that make up a model version.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ModelVersion {
    pub hash: String,
    pub sql_hash: String,
    pub config_hash: String,
    pub contract_hash: String,
    pub dependency_hash: String,
    pub source_state_hash: String,
    pub compiler_version: String,
    pub target_hash: String,
}

/// Ends the hash of a materialisation that holds only some partitions of a version.
const PARTIAL: &str = "+partitions";

impl ModelVersion {
    /// This version as built one partition at a time: a record of it says
    /// nothing about the partitions that were not built.
    pub fn partial(mut self) -> Self {
        if !self.is_partial() {
            self.hash.push_str(PARTIAL);
        }
        self
    }

    pub fn is_partial(&self) -> bool {
        self.hash.ends_with(PARTIAL)
    }

    /// The hash of the version, whether all of it was built or not.
    pub fn content_hash(&self) -> &str {
        self.hash.strip_suffix(PARTIAL).unwrap_or(&self.hash)
    }

    /// The short display form used in plans and inspect output.
    pub fn short(&self) -> &str {
        self.hash.get(..7).unwrap_or(&self.hash)
    }
}

/// Inputs used to derive a model version.
#[derive(Clone, Debug, Default)]
pub struct VersionInputs {
    /// Canonical SQL string (serialised AST).
    pub canonical_sql: String,
    /// Stable representation of semantic configuration.
    pub config: String,
    /// Stable representation of the contract and assertions.
    pub contract: String,
    /// `dependency logical name -> dependency version hash`.
    pub dependencies: Vec<(String, String)>,
    /// `source logical name -> source state`.
    pub sources: Vec<(String, String)>,
    /// Physical target slot and materialisation — `schema.table|materialization`
    /// — deliberately without the catalog (an environment binding, not part
    /// of what the model computes).
    pub target: String,
}

/// The named version inputs, retained so plans and `explain` can say *which*
/// dependency version or source state changed rather than just *that* one
/// did. Persisted alongside materialised-version records in state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionDetail {
    /// `dependency logical name -> dependency version hash`.
    pub dependencies: std::collections::BTreeMap<String, String>,
    /// `source logical name -> observed source state`: [`UNOBSERVED`] when the source has
    /// none to show, `""` when it was not looked at.
    pub sources: std::collections::BTreeMap<String, String>,
}

/// Derive a model version from its inputs.
pub fn model_version(inputs: &VersionInputs) -> ModelVersion {
    let mut dependencies = inputs.dependencies.clone();
    dependencies.sort();
    dependencies.dedup();

    let dependency_hash = hash_lines(
        dependencies
            .iter()
            .map(|(name, version)| format!("{name}={version}")),
    );

    let mut sources = inputs.sources.clone();
    sources.sort();
    sources.dedup();
    let source_state_hash = hash_lines(
        sources
            .iter()
            .map(|(name, state)| format!("{name}={state}")),
    );

    let sql_hash = sha256_hex(&inputs.canonical_sql);
    let config_hash = sha256_hex(&inputs.config);
    let contract_hash = sha256_hex(&inputs.contract);
    let target_hash = sha256_hex(&inputs.target);
    let compiler_version = COMPILER_SEMANTICS_VERSION.to_string();

    let combined = [
        ("sql", sql_hash.clone()),
        ("config", config_hash.clone()),
        ("contract", contract_hash.clone()),
        ("dependencies", dependency_hash.clone()),
        ("sources", source_state_hash.clone()),
        ("compiler", compiler_version.clone()),
        ("target", target_hash.clone()),
    ];
    let hash = hash_lines(
        combined
            .iter()
            .map(|(label, value)| format!("{label}={value}")),
    );

    ModelVersion {
        hash,
        sql_hash,
        config_hash,
        contract_hash,
        dependency_hash,
        source_state_hash,
        compiler_version,
        target_hash,
    }
}

/// The state of a source that was looked at and has none to show. Unlike a
/// state that nobody asked for, it means that the source can have changed.
pub const UNOBSERVED: &str = "unobserved";

/// Supplies source state for versioning external relations.
pub trait SourceStateProvider: Send + Sync {
    fn source_state(&self, source: &SourceId) -> Option<String>;
}

/// A provider that reports no source state.
#[derive(Clone, Debug, Default)]
pub struct EmptySourceStateProvider;

impl SourceStateProvider for EmptySourceStateProvider {
    fn source_state(&self, _source: &SourceId) -> Option<String> {
        None
    }
}

/// A fixed source-state provider for tests.
#[derive(Clone, Debug, Default)]
pub struct StaticSourceStateProvider {
    states: std::collections::BTreeMap<String, String>,
}

impl StaticSourceStateProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, source: &str, state: impl Into<String>) -> &mut Self {
        self.states.insert(source.to_string(), state.into());
        self
    }
}

impl SourceStateProvider for StaticSourceStateProvider {
    fn source_state(&self, source: &SourceId) -> Option<String> {
        self.states.get(&source.logical_name()).cloned()
    }
}

/// The version of a model, keyed by its identity, used while compiling.
pub type ModelVersions = std::collections::BTreeMap<ModelId, ModelVersion>;

fn hash_lines<I, S>(lines: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line.as_ref().as_bytes());
        hasher.update(b"\n");
    }
    hex(hasher.finalize())
}

/// Lower-case hex SHA-256 of a string.
pub fn sha256_hex(value: &str) -> String {
    sha256_bytes_hex(value.as_bytes())
}

/// Lower-case hex SHA-256 of raw bytes.
pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    hex(Sha256::digest(bytes))
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    let mut output = String::new();
    for byte in bytes.as_ref() {
        output.push_str(&format!("{byte:02x}"));
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equivalent_inputs_hash_equally() {
        let a = model_version(&VersionInputs {
            canonical_sql: "SELECT * FROM assay.raw".to_string(),
            ..Default::default()
        });
        let b = model_version(&VersionInputs {
            canonical_sql: "SELECT * FROM assay.raw".to_string(),
            ..Default::default()
        });
        assert_eq!(a.hash, b.hash);
    }

    #[test]
    fn changed_sql_changes_hash() {
        let a = model_version(&VersionInputs {
            canonical_sql: "SELECT * FROM assay.raw".to_string(),
            ..Default::default()
        });
        let b = model_version(&VersionInputs {
            canonical_sql: "SELECT id FROM assay.raw".to_string(),
            ..Default::default()
        });
        assert_ne!(a.hash, b.hash);
    }

    #[test]
    fn dependency_change_changes_hash() {
        let base = model_version(&VersionInputs {
            dependencies: vec![("assay.raw".to_string(), "v1".to_string())],
            ..Default::default()
        });
        let changed = model_version(&VersionInputs {
            dependencies: vec![("assay.raw".to_string(), "v2".to_string())],
            ..Default::default()
        });
        assert_ne!(base.hash, changed.hash);
        assert_ne!(base.dependency_hash, changed.dependency_hash);
        assert_eq!(base.sql_hash, changed.sql_hash);
    }
}
