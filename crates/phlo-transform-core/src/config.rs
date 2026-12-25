//! Minimal workspace configuration.
//!
//! Phase 1 reads discovery includes/excludes, workspace defaults and the
//! materialisation metadata needed by the MVP engine. Everything else is
//! inferred.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use globset::{GlobBuilder, GlobMatcher};
use phlo_transform_sql::Materialization;
use serde::Deserialize;
use walkdir::WalkDir;

use crate::diagnostics::{codes, Diagnostic};

/// The workspace's settings file. The rest of its settings may be in the files
/// that it includes and in [`CONTRACT_FILES`].
pub const CONFIG_FILE: &str = "phlo.toml";
/// Read as part of the configuration without being included.
const CONTRACT_FILES: &str = "contracts/**/*.toml";
const INCLUDE: &str = "include";

/// Contents of `phlo.toml` and the files that belong to it.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct PhloConfig {
    /// The file that each setting is in.
    #[serde(skip)]
    origins: BTreeMap<Vec<String>, String>,
    pub transform: TransformConfig,
    /// Per-model contracts, keyed by model name (dots or underscores).
    pub model: BTreeMap<String, ModelContractConfig>,
    pub dependencies: DependenciesConfig,
    /// `[seeds]` — default schema for discovered CSV seeds.
    pub seeds: SeedsConfig,
    /// `[seed."<name>"]` — per-seed overrides.
    pub seed: BTreeMap<String, SeedConfig>,
}

/// The `[seeds]` section: defaults for `seeds/**/*.csv` files.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SeedsConfig {
    /// Schema the seed CSVs are loaded into (workspace default schema
    /// applies when unset).
    pub schema: Option<String>,
}

/// A `[seed."<name>"]` section.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SeedConfig {
    /// Per-seed target schema override.
    pub schema: Option<String>,
}

/// Cross-workflow dependency policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossWorkflowPolicy {
    #[default]
    Allow,
    Warn,
    Error,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DependenciesConfig {
    pub cross_workflow: CrossWorkflowPolicy,
}

/// A `[model.<name>]` section.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelContractConfig {
    /// `[model.<name>.contract]`.
    pub contract: ContractSettings,
    /// `[model.<name>.columns.<column>]`.
    pub columns: BTreeMap<String, ColumnContractConfig>,
    /// `[model.<name>.incremental]`.
    pub incremental: IncrementalModelConfig,
    /// `[model.<name>.diff]`.
    pub diff: DiffConfig,
    /// `[model.<name>.renames]` — column renames the model declares
    /// (`new name = "old name"`).
    pub renames: BTreeMap<String, String>,
}

/// The `[model.<name>.diff]` settings.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiffConfig {
    pub max_added_rows: Option<i64>,
    pub max_removed_rows: Option<i64>,
    pub max_modified_rows: Option<i64>,
    pub max_changed_fraction: Option<f64>,
    pub require_full_diff: bool,
    pub require_keyed_diff: bool,
    /// `[model.<name>.diff.columns.<column>]`.
    pub columns: BTreeMap<String, ToleranceConfig>,
}

/// Per-column numeric tolerances for diffing.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToleranceConfig {
    pub absolute_tolerance: Option<f64>,
    pub relative_tolerance: Option<f64>,
}

/// The `[model.<name>.incremental]` settings.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IncrementalModelConfig {
    pub strategy: Option<String>,
    pub key: Option<String>,
    pub partition: Option<String>,
    pub column: Option<String>,
    /// Overlap for `time-window`, e.g. `2h`.
    pub overlap: Option<String>,
}

/// The `[model.<name>.contract]` settings.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ContractSettings {
    /// When true, contract violations are errors; otherwise warnings.
    pub enforced: bool,
}

/// A `[model.<name>.columns.<column>]` section.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ColumnContractConfig {
    #[serde(rename = "type")]
    pub data_type: Option<String>,
    pub nullable: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TransformConfig {
    /// Namespace used for files directly inside `transforms/`.
    pub default_namespace: Option<String>,
    /// Workspace default materialisation (`view` or `table`).
    pub default_materialization: Option<String>,
    /// Default Trino catalog for physical targets.
    pub default_catalog: Option<String>,
    /// Default Trino schema for physical targets.
    pub default_schema: Option<String>,
    pub discovery: DiscoveryConfig,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiscoveryConfig {
    /// Additional include globs, relative to the workspace root.
    pub include: Vec<String>,
    /// Additional exclude globs, relative to the workspace root.
    pub exclude: Vec<String>,
}

/// Contents of an optional `transform.toml` at a transform root.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TransformRootConfig {
    pub namespace: Option<String>,
    /// Root-level default materialisation.
    #[serde(deserialize_with = "materialization")]
    pub materialized: Option<Materialization>,
    /// Root-level owner.
    pub owner: Option<String>,
    /// Root-level tags.
    pub tags: Vec<String>,
    /// Folder-level overrides, keyed by folder path.
    pub folder: BTreeMap<String, FolderConfig>,
}

/// A `[folder.<path>]` section inside `transform.toml`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FolderConfig {
    #[serde(deserialize_with = "materialization")]
    pub materialized: Option<Materialization>,
    pub owner: Option<String>,
    pub tags: Vec<String>,
    pub schema: Option<String>,
}

fn materialization<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Materialization>, D::Error> {
    let value = String::deserialize(deserializer)?;
    match Materialization::parse(&value) {
        Some(parsed) => Ok(Some(parsed)),
        None => Err(serde::de::Error::custom(format!(
            "unknown materialisation `{value}`; use `view`, `table`, `incremental` or `ephemeral`"
        ))),
    }
}

/// The sections that a workspace can have. Phlo reads `[phlo_transform]`.
const SECTIONS: [&str; 7] = [
    INCLUDE,
    "transform",
    "model",
    "dependencies",
    "seeds",
    "seed",
    "phlo_transform",
];

impl PhloConfig {
    /// Sections that nothing reads, such as a misspelt `[modle]`, with their files.
    pub fn unknown_sections(&self) -> impl Iterator<Item = (&str, &str)> {
        self.origins
            .iter()
            .filter(|(key, _)| key.len() == 1 && !SECTIONS.contains(&key[0].as_str()))
            .map(|(key, file)| (key[0].as_str(), file.as_str()))
    }

    /// The files that hold the setting at `path` or a part of it.
    pub fn files_of<'a>(&'a self, path: &'a [&'a str]) -> impl Iterator<Item = &'a str> {
        self.origins
            .iter()
            .filter(move |(key, _)| key.iter().zip(path).all(|(have, want)| have == want))
            .map(|(_, file)| file.as_str())
    }

    /// The file to name in a message about the setting at `path`.
    pub fn file_of<'a>(&'a self, path: &'a [&'a str]) -> &'a str {
        self.files_of(path).last().unwrap_or(CONFIG_FILE)
    }
}

/// Which files, besides `phlo.toml` itself, hold the workspace's settings.
pub struct ConfigFiles {
    included: Vec<(String, GlobMatcher)>,
    contracts: GlobMatcher,
}

impl ConfigFiles {
    /// Read the `include` list of a `phlo.toml`.
    pub fn of(main: &str) -> Result<Self, Diagnostic> {
        let document = parse_table(CONFIG_FILE, main)?;
        let misplaced = document
            .get("transform")
            .and_then(|section| section.get(INCLUDE));
        if misplaced.is_some() {
            return Err(invalid(
                CONFIG_FILE,
                "`include` is inside `[transform]`; write it above the first section",
            ));
        }
        let patterns: Vec<String> = match document.get(INCLUDE) {
            None => Vec::new(),
            Some(value) => value.clone().try_into().map_err(|_| {
                invalid(
                    CONFIG_FILE,
                    "`include` is a list of files, such as [\"config/*.toml\"]",
                )
            })?,
        };
        let included = patterns
            .into_iter()
            .map(|pattern| Ok((pattern.clone(), matcher(&pattern)?)))
            .collect::<Result<_, Diagnostic>>()?;
        Ok(Self {
            included,
            contracts: matcher(CONTRACT_FILES)?,
        })
    }

    /// Whether a workspace-relative path is one of these files.
    pub fn contains(&self, path: &str) -> bool {
        path != CONFIG_FILE
            && (self.contracts.is_match(path)
                || self.included.iter().any(|(_, glob)| glob.is_match(path)))
    }

    /// The files in the workspace. An entry that finds none is an error: what
    /// it should have brought in would otherwise be missing in silence.
    fn find(&self, workspace_root: &Path) -> Result<BTreeSet<String>, Diagnostic> {
        let mut found = files_matching(workspace_root, CONTRACT_FILES, &self.contracts);
        for (pattern, glob) in &self.included {
            let files = files_matching(workspace_root, pattern, glob);
            if files.is_empty() {
                return Err(invalid(
                    CONFIG_FILE,
                    format!("`include` names `{pattern}`, and there is no such file"),
                ));
            }
            found.extend(files);
        }
        found.remove(CONFIG_FILE);
        Ok(found)
    }
}

fn matcher(pattern: &str) -> Result<GlobMatcher, Diagnostic> {
    let inside = Path::new(pattern)
        .components()
        .all(|part| matches!(part, Component::Normal(_)));
    if !inside || pattern.contains(['\\', '[', ']', '{', '}']) || !pattern.ends_with(".toml") {
        return Err(invalid(
            CONFIG_FILE,
            format!("`include` names `{pattern}`; name .toml files in this workspace, such as `config/*.toml`"),
        ));
    }
    GlobBuilder::new(pattern)
        .literal_separator(true)
        .build()
        .map(|glob| glob.compile_matcher())
        .map_err(|error| invalid(CONFIG_FILE, format!("`include` names `{pattern}`: {error}")))
}

fn files_matching(workspace_root: &Path, pattern: &str, glob: &GlobMatcher) -> BTreeSet<String> {
    // Only the folder before the first wildcard can hold a match.
    let literal = pattern.split(['*', '?']).next().unwrap_or_default();
    let start = if literal == pattern {
        workspace_root.join(pattern)
    } else {
        workspace_root.join(literal.rsplit_once('/').map_or("", |(folder, _)| folder))
    };
    WalkDir::new(start)
        .follow_links(true)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_file())
        .filter_map(|entry| {
            let relative = entry.path().strip_prefix(workspace_root).ok()?;
            Some(relative.to_string_lossy().replace('\\', "/"))
        })
        .filter(|path| glob.is_match(path))
        .collect()
}

fn invalid(file: &str, problem: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error(
        codes::CONFIG_INVALID,
        format!("invalid {}: {problem}", file_name(file)),
    )
    .with_path(file)
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn parse_table(file: &str, text: &str) -> Result<toml::Table, Diagnostic> {
    text.parse().map_err(|error| invalid(file, error))
}

/// Read one configuration from the files that hold it, `phlo.toml` first.
///
/// A setting may be in one file only. Which of two would win is not something
/// to guess, and a contract could be weakened that way without anyone seeing it.
pub fn parse_phlo_config(files: &[(String, String)]) -> Result<PhloConfig, Diagnostic> {
    let mut merged = toml::Table::new();
    let mut origins = BTreeMap::new();
    for (file, text) in files {
        // Each file by itself first, so that a wrong value is reported with its line.
        toml::from_str::<PhloConfig>(text).map_err(|error| invalid(file, error))?;
        let table = parse_table(file, text)?;
        if file != CONFIG_FILE && table.contains_key(INCLUDE) {
            return Err(invalid(
                file,
                format!("only {CONFIG_FILE} can include other files"),
            ));
        }
        merge(&mut merged, table, file, &mut Vec::new(), &mut origins)?;
    }
    let mut config: PhloConfig = merged
        .try_into()
        .map_err(|error| invalid(CONFIG_FILE, error))?;
    config.origins = origins;
    Ok(config)
}

fn merge(
    into: &mut toml::Table,
    from: toml::Table,
    file: &str,
    path: &mut Vec<String>,
    origins: &mut BTreeMap<Vec<String>, String>,
) -> Result<(), Diagnostic> {
    for (key, value) in from {
        path.push(key.clone());
        match (into.get_mut(&key), value) {
            (Some(toml::Value::Table(have)), toml::Value::Table(more)) => {
                merge(have, more, file, path, origins)?;
            }
            (Some(_), _) => {
                let other = origins
                    .iter()
                    .find(|(key, _)| key.starts_with(path))
                    .map_or(CONFIG_FILE, |(_, file)| file);
                return Err(invalid(
                    file,
                    format!(
                        "`{}` is also set in {other}; keep one of them",
                        path.join(".")
                    ),
                ));
            }
            (None, toml::Value::Table(more)) => {
                origins.insert(path.clone(), file.to_string());
                let mut table = toml::Table::new();
                merge(&mut table, more, file, path, origins)?;
                into.insert(key, toml::Value::Table(table));
            }
            (None, value) => {
                origins.insert(path.clone(), file.to_string());
                into.insert(key, value);
            }
        }
        path.pop();
    }
    Ok(())
}

/// Read `phlo.toml`, the files it includes and the contracts, as far as they exist.
pub fn read_phlo_config(workspace_root: &Path) -> Result<PhloConfig, Diagnostic> {
    let read = |file: &str| {
        std::fs::read_to_string(workspace_root.join(file)).map_err(|error| {
            Diagnostic::error(
                codes::CONFIG_INVALID,
                format!("could not read {}: {error}", file_name(file)),
            )
            .with_path(file)
        })
    };
    let main = if workspace_root.join(CONFIG_FILE).is_file() {
        read(CONFIG_FILE)?
    } else {
        String::new()
    };
    let others = ConfigFiles::of(&main)?.find(workspace_root)?;
    let mut files = vec![(CONFIG_FILE.to_string(), main)];
    for file in others {
        let text = read(&file)?;
        files.push((file, text));
    }
    parse_phlo_config(&files)
}

/// Read an optional `transform.toml` at a root directory.
pub fn read_root_config(
    workspace_root: &Path,
    root_dir: &Path,
) -> Result<TransformRootConfig, Diagnostic> {
    let path = workspace_root.join(root_dir).join("transform.toml");
    if !path.is_file() {
        return Ok(TransformRootConfig::default());
    }
    let text = std::fs::read_to_string(&path).map_err(|error| {
        Diagnostic::error(
            codes::CONFIG_INVALID,
            format!("could not read transform.toml: {error}"),
        )
        .with_path(display_path(root_dir, "transform.toml"))
    })?;
    toml::from_str(&text).map_err(|error| {
        Diagnostic::error(
            codes::CONFIG_INVALID,
            format!("invalid transform.toml: {error}"),
        )
        .with_path(display_path(root_dir, "transform.toml"))
    })
}

fn display_path(directory: &Path, file: &str) -> String {
    let joined = directory.join(file);
    joined.to_string_lossy().replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTRACT: &str = "[model.\"gold.sales\"]\ncontract = { enforced = true }\n";

    fn read(files: &[(&str, &str)]) -> Result<PhloConfig, Diagnostic> {
        let workspace = tempfile::tempdir().expect("tempdir");
        for (path, text) in files {
            let path = workspace.path().join(path);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            std::fs::write(path, text).expect("write");
        }
        read_phlo_config(workspace.path())
    }

    fn refusal(files: &[(&str, &str)]) -> (String, String) {
        let diagnostic = read(files).expect_err("should be refused");
        (diagnostic.path.unwrap_or_default(), diagnostic.message)
    }

    #[test]
    fn contracts_are_read_without_being_included() {
        for files in [
            vec![("contracts/sales.toml", CONTRACT)],
            vec![("phlo.toml", ""), ("contracts/gold/sales.toml", CONTRACT)],
            vec![
                (
                    "phlo.toml",
                    "[model.\"gold.sales\".columns]\ncity = { type = \"varchar\" }\n",
                ),
                ("contracts/sales.toml", CONTRACT),
                ("contracts/uploads/1.json", "{}"),
            ],
        ] {
            let config = read(&files).expect("readable");
            assert!(config.model["gold.sales"].contract.enforced, "{files:?}");
        }
    }

    #[test]
    fn included_files_are_part_of_the_configuration() {
        let main =
            "include = [\"config/*.toml\", \"seeds.toml\"]\n[transform]\ndefault_schema = \"a\"\n";
        let config = read(&[
            ("phlo.toml", main),
            (
                "config/tables.toml",
                "[transform]\ndefault_materialization = \"table\"\n",
            ),
            (
                "config/deeper/not.toml",
                "[transform]\ndefault_schema = \"b\"\n",
            ),
            ("seeds.toml", "[seeds]\nschema = \"raw\"\n"),
        ])
        .expect("readable");
        assert_eq!(config.transform.default_schema.as_deref(), Some("a"));
        assert_eq!(
            config.transform.default_materialization.as_deref(),
            Some("table")
        );
        assert_eq!(config.seeds.schema.as_deref(), Some("raw"));
        assert_eq!(
            config.file_of(&["transform", "default_materialization"]),
            "config/tables.toml"
        );
    }

    #[test]
    fn a_setting_in_two_files_names_both() {
        let (path, message) = refusal(&[
            ("phlo.toml", CONTRACT),
            (
                "contracts/sales.toml",
                "[model.\"gold.sales\"]\ncontract = { enforced = false }\n",
            ),
        ]);
        assert_eq!(path, "contracts/sales.toml");
        assert!(
            message.contains("`model.gold.sales.contract.enforced` is also set in phlo.toml"),
            "{message}"
        );
    }

    #[test]
    fn a_mistake_is_reported_with_its_file() {
        let (path, message) = refusal(&[(
            "contracts/sales.toml",
            "[model.\"gold.sales\"]\ncontract = { enforced = 1 }\n",
        )]);
        assert_eq!(path, "contracts/sales.toml");
        assert!(message.contains("line 2"), "{message}");
    }

    #[test]
    fn a_misspelt_setting_is_refused() {
        for (text, name) in [
            ("[transform]\ndefault_shema = \"a\"\n", "default_shema"),
            ("[model.a.contract]\nenforce = true\n", "enforce"),
            ("[model.a.columns]\nid = { typ = \"bigint\" }\n", "typ"),
            ("[model.a.incremental]\nkeys = \"id\"\n", "keys"),
            ("[model.a]\ncolumn = {}\n", "column"),
        ] {
            let (path, message) = refusal(&[("phlo.toml", text)]);
            assert_eq!(path, "phlo.toml");
            assert!(
                message.contains(&format!("unknown field `{name}`")),
                "{message}"
            );
        }
        let workspace = tempfile::tempdir().expect("tempdir");
        for text in [
            "[folder.marts]\nmaterialised = \"table\"\n",
            "materialized = \"tabel\"\n",
        ] {
            std::fs::write(workspace.path().join("transform.toml"), text).expect("write");
            assert!(
                read_root_config(workspace.path(), Path::new("")).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn a_section_that_nothing_reads_is_named() {
        let config = read(&[(
            "phlo.toml",
            "[modle.a.contract]\nenforced = true\n[phlo_transform.sources]\n",
        )])
        .expect("readable");
        assert_eq!(
            config.unknown_sections().collect::<Vec<_>>(),
            [("modle", "phlo.toml")]
        );
    }

    #[test]
    fn an_include_that_brings_in_nothing_is_refused() {
        for (main, expected) in [
            ("include = [\"config/*.toml\"]", "there is no such file"),
            ("include = [\"missing.toml\"]", "there is no such file"),
            ("include = [\"../other.toml\"]", "in this workspace"),
            ("include = [\"/etc/other.toml\"]", "in this workspace"),
            ("include = [\"phlo.yaml\"]", "name .toml files"),
            ("include = [\"[ab].toml\"]", "name .toml files"),
            ("include = \"other.toml\"", "is a list of files"),
            (
                "[transform]\ninclude = [\"other.toml\"]",
                "above the first section",
            ),
        ] {
            let (path, message) = refusal(&[("phlo.toml", main)]);
            assert_eq!(path, "phlo.toml");
            assert!(message.contains(expected), "{main}: {message}");
        }
        let (path, message) = refusal(&[
            ("phlo.toml", "include = [\"other.toml\"]"),
            ("other.toml", "include = [\"third.toml\"]"),
        ]);
        assert_eq!(path, "other.toml");
        assert!(message.contains("only phlo.toml can include"), "{message}");
    }
}
