//! The native phlo filesystem frontend.
//!
//! Discovers `.sql` transforms across the conventional roots
//! (`transforms/**` and `domains/*/transform/**`) plus any configured
//! includes, derives stable logical identities, and lowers everything into a
//! frontend-agnostic [`SemanticProject`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use phlo_transform_sql::{is_sql_type, parse_directives, IncrementalStrategy, Materialization};
use walkdir::{DirEntry, WalkDir};

use crate::config::{
    read_phlo_config, read_root_config, FolderConfig, IncrementalModelConfig, ModelContractConfig,
    PhloConfig, TransformRootConfig,
};
use crate::diagnostics::{codes, Diagnostic};
use crate::identity::{IdentityError, ModelId, Namespace};
use crate::model::{
    FrontendKind, ModelConfig, ModelOrigin, RootKind, RootNamespaceStrategy, RootRef,
    SemanticModel, SemanticProject, SemanticSeed, SemanticTest, TestId, TransformRoot,
    TransformRootId, WorkspaceDefaults,
};
use crate::semantic::{ColumnContract, ColumnTolerance, DataType, DiffPolicySpec, ModelContract};

const DEFAULT_INCLUDES: &[&str] = &["transforms/**", "domains/*/transform/**"];
/// Tests of the whole workspace, and the checks of one domain.
const TEST_INCLUDES: [&str; 2] = ["tests/**", "domains/*/checks/**"];
const DEFAULT_EXCLUDES: &[&str] = &[
    "**/target/**",
    "**/.phlo/**",
    "**/.git/**",
    "**/node_modules/**",
];

/// Load and lower a native phlo workspace.
///
/// Fatal setup problems (a missing workspace root or unreadable config) are
/// returned as `Err`. Per-file problems are attached to
/// [`SemanticProject::diagnostics`] so that `check` can report them all.
pub fn load_project(workspace_root: &Path) -> Result<SemanticProject, Vec<Diagnostic>> {
    if !workspace_root.is_dir() {
        return Err(vec![Diagnostic::error(
            codes::PROJECT_WORKSPACE_NOT_FOUND,
            format!(
                "workspace root `{}` does not exist or is not a directory",
                workspace_root.to_string_lossy()
            ),
        )
        .with_path(workspace_root.to_string_lossy().replace('\\', "/"))]);
    }

    let config = match read_phlo_config(workspace_root) {
        Ok(config) => config,
        Err(diagnostic) => return Err(vec![diagnostic]),
    };

    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    let include = match build_globset(&combined_includes(&config)) {
        Ok(globset) => globset,
        Err(diagnostic) => return Err(vec![diagnostic]),
    };
    let exclude = match build_globset(&combined_excludes(&config)) {
        Ok(globset) => globset,
        Err(diagnostic) => return Err(vec![diagnostic]),
    };

    let mut walk_warnings: BTreeSet<String> = BTreeSet::new();
    let files = walk_sql_files(
        workspace_root,
        &include,
        &exclude,
        &mut diagnostics,
        &mut walk_warnings,
    );

    // First pass: derive identity and root membership for each file.
    let mut derived: Vec<DerivedFile> = Vec::with_capacity(files.len());
    for relative_path in files {
        match derive_identity(workspace_root, &relative_path, &config) {
            Ok(identity) => derived.push(DerivedFile {
                relative_path,
                identity,
            }),
            Err(diagnostic) => diagnostics.push(diagnostic),
        }
    }

    // Assign deterministic root ids.
    let mut root_infos: BTreeMap<PathBuf, RootInfo> = BTreeMap::new();
    for file in &derived {
        root_infos
            .entry(file.identity.root_dir.clone())
            .or_insert_with(|| RootInfo {
                strategy: file.identity.root_strategy.clone(),
                kind: file.identity.kind,
            });
    }
    let root_ids: BTreeMap<PathBuf, TransformRootId> = root_infos
        .keys()
        .enumerate()
        .map(|(position, path)| (path.clone(), TransformRootId(position as u32)))
        .collect();

    detect_duplicate_namespaces(&root_infos, &mut diagnostics);

    let roots: Vec<TransformRoot> = root_infos
        .iter()
        .map(|(path, info)| TransformRoot {
            id: root_ids[path],
            path: path.clone(),
            strategy: info.strategy.clone(),
            kind: info.kind,
        })
        .collect();

    for (section, file) in config.unknown_sections() {
        diagnostics.push(
            Diagnostic::warning(
                codes::CONFIG_INVALID,
                format!("nothing reads the section `{section}`"),
            )
            .with_path(file),
        );
    }

    let defaults = workspace_defaults(&config, &mut diagnostics);

    // Second pass: read SQL, lower directives and build semantic models.
    let mut models: Vec<SemanticModel> = Vec::with_capacity(derived.len());
    for file in &derived {
        match lower_model(workspace_root, file, &root_ids, &defaults) {
            Ok(Some(model)) => models.push(model),
            Ok(None) => {}
            Err(diagnostic) => diagnostics.push(diagnostic),
        }
    }

    models.sort_by(|left, right| left.id.cmp(&right.id));

    apply_model_sections(&config, &mut models, &mut diagnostics);

    let tests = load_tests(workspace_root, &mut diagnostics, &mut walk_warnings);
    let seeds = load_seeds(workspace_root, &config, &mut diagnostics);

    if roots.is_empty() {
        diagnostics.push(
            Diagnostic::warning(
                codes::PROJECT_NO_ROOTS,
                format!(
                    "no transforms discovered under `{}`",
                    workspace_root.to_string_lossy().replace('\\', "/")
                ),
            )
            .with_help(
                "expected `transforms/**` or `domains/*/transform/**`, or a \
                 `[transform.discovery] include` glob in phlo.toml — pass `-r` if this is \
                 not the workspace you meant",
            ),
        );
    }

    Ok(SemanticProject {
        workspace_root: Some(workspace_root.to_path_buf()),
        roots,
        models,
        tests,
        seeds,
        defaults,
        cross_domain: config.dependencies.cross_domain,
        diagnostics,
    })
}

fn workspace_defaults(config: &PhloConfig, diagnostics: &mut Vec<Diagnostic>) -> WorkspaceDefaults {
    let materialization = match config.transform.default_materialization.as_deref() {
        Some(value) => Materialization::parse(value).unwrap_or_else(|| {
            diagnostics.push(
                Diagnostic::error(
                    codes::CONFIG_INVALID,
                    format!("unknown default_materialization `{value}`"),
                )
                .with_path(config.file_of(&["transform", "default_materialization"]))
                .with_help("expected `view` or `table`"),
            );
            Materialization::View
        }),
        None => Materialization::View,
    };

    WorkspaceDefaults {
        materialization,
        catalog: config.transform.default_catalog.clone(),
        schema: config.transform.default_schema.clone(),
    }
}

/// Apply each `[model.<name>]` section to the model it names. The name is the
/// model's own (`"gold.daily_sales"`) or, so that it needs no quotes, the same
/// with underscores for the dots (`gold_daily_sales`). A name that fits no
/// model is an error: its contract would otherwise be ignored in silence.
fn apply_model_sections(
    config: &PhloConfig,
    models: &mut [SemanticModel],
    diagnostics: &mut Vec<Diagnostic>,
) {
    // Which section already set a model, so that a second one cannot undo it.
    let mut set_by: BTreeMap<usize, &String> = BTreeMap::new();
    for (key, section) in &config.model {
        let exact = models
            .iter()
            .position(|model| model.id.logical_name() == *key);
        let matched: Vec<usize> = match exact {
            Some(index) => vec![index],
            None => models
                .iter()
                .enumerate()
                .filter(|(_, model)| model.id.logical_name().replace('.', "_") == *key)
                .map(|(index, _)| index)
                .collect(),
        };
        let problem = match matched.as_slice() {
            [index] if set_by.contains_key(index) => format!(
                "`[model.{key}]` and `[model.{}]` are for the same model; keep one of them",
                set_by[index]
            ),
            [index] => {
                set_by.insert(*index, key);
                let model = &mut models[*index];
                let mut problems = Vec::new();
                model.contract = contract_from_section(section, &mut problems);
                if let Err(problem) = apply_incremental_config(&mut model.config, section) {
                    problems.push(Diagnostic::error(codes::CONFIG_INVALID, problem));
                }
                apply_diff_config(&mut model.config, section);
                diagnostics.extend(problems.into_iter().map(|mut problem| {
                    problem.message = format!(
                        "`[model.\"{}\"]`: {}",
                        model.id.logical_name(),
                        problem.message
                    );
                    problem
                        .of_models([&model.id])
                        .with_path(config.file_of(&["model", key]))
                }));
                continue;
            }
            [] => format!("`[model.{key}]` names no model in this workspace"),
            _ => format!("`[model.{key}]` names more than one model"),
        };
        diagnostics.push(
            Diagnostic::error(codes::CONFIG_INVALID, problem)
                .of_models(matched.iter().map(|index| &models[*index].id))
                .with_path(config.file_of(&["model", key]))
                .with_help("Write the model's full name in quotes: `[model.\"gold.orders\"]`"),
        );
    }
}

fn contract_from_section(
    section: &ModelContractConfig,
    problems: &mut Vec<Diagnostic>,
) -> Option<ModelContract> {
    if !section.contract.enforced && section.columns.is_empty() && section.renames.is_empty() {
        return None;
    }
    Some(ModelContract {
        enforced: section.contract.enforced,
        columns: section
            .columns
            .iter()
            .map(|(name, column)| ColumnContract {
                name: name.clone(),
                data_type: column.data_type.as_deref().and_then(|text| {
                    let data_type = DataType::parse_trino(text);
                    if !data_type.is_known() {
                        // A type of one engine is no mistake; it is only not compared.
                        problems.push(match is_sql_type(text) {
                            true => Diagnostic::warning(
                                codes::CONFIG_INVALID,
                                format!("the type `{text}` of column `{name}` is not checked"),
                            ),
                            false => Diagnostic::error(
                                codes::CONFIG_INVALID,
                                format!("column `{name}` has the unknown type `{text}`"),
                            ),
                        });
                        return None;
                    }
                    Some(data_type)
                }),
                nullable: column.nullable,
            })
            .collect(),
        renames: section.renames.clone(),
    })
}

/// Apply `[model.<name>.incremental]` to a model's effective config.
fn apply_incremental_config(
    config: &mut ModelConfig,
    section: &ModelContractConfig,
) -> Result<(), String> {
    let incremental = &section.incremental;
    if *incremental == IncrementalModelConfig::default() {
        return Ok(());
    }
    if config.incremental.is_none() {
        config.incremental = Some(build_incremental(incremental)?);
        config.materialization = Materialization::Incremental;
    }
    let Some(overlap) = incremental.overlap.as_deref() else {
        return Ok(());
    };
    let seconds = parse_overlap_seconds(overlap)
        .ok_or_else(|| format!("`overlap = \"{overlap}\"` is not a time such as `30m` or `2h`"))?;
    match &mut config.incremental {
        Some(IncrementalStrategy::TimeWindow {
            overlap_seconds, ..
        }) => {
            *overlap_seconds = Some(seconds);
            Ok(())
        }
        _ => Err("`overlap` is only for the `time-window` strategy".to_string()),
    }
}

/// Apply `[model.<name>.diff]` to a model's effective config.
fn apply_diff_config(config: &mut ModelConfig, section: &ModelContractConfig) {
    let diff = &section.diff;
    let has_policy = diff.max_added_rows.is_some()
        || diff.max_removed_rows.is_some()
        || diff.max_modified_rows.is_some()
        || diff.max_changed_fraction.is_some()
        || diff.require_full_diff
        || diff.require_keyed_diff
        || !diff.columns.is_empty();
    if !has_policy {
        return;
    }
    let tolerances = diff
        .columns
        .iter()
        .map(|(name, tolerance)| {
            (
                name.clone(),
                ColumnTolerance {
                    absolute: tolerance.absolute_tolerance,
                    relative: tolerance.relative_tolerance,
                },
            )
        })
        .collect();
    config.diff = Some(DiffPolicySpec {
        max_added_rows: diff.max_added_rows,
        max_removed_rows: diff.max_removed_rows,
        max_modified_rows: diff.max_modified_rows,
        max_changed_fraction: diff.max_changed_fraction,
        require_full_diff: diff.require_full_diff,
        require_keyed_diff: diff.require_keyed_diff,
        tolerances,
    });
}

fn build_incremental(config: &IncrementalModelConfig) -> Result<IncrementalStrategy, String> {
    let columns = |name: &str, value: &Option<String>| -> Result<Vec<String>, String> {
        let columns: Vec<String> = value
            .as_deref()
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect();
        match columns.is_empty() {
            true => Err(format!("this incremental strategy needs `{name}`")),
            false => Ok(columns),
        }
    };
    let strategy = config.strategy.as_deref().unwrap_or_default().trim();
    match strategy.to_ascii_lowercase().as_str() {
        "append" => Ok(IncrementalStrategy::Append),
        "key" => Ok(IncrementalStrategy::Key {
            columns: columns("key", &config.key)?,
        }),
        "partition" => Ok(IncrementalStrategy::Partition {
            columns: columns("partition", &config.partition)?,
        }),
        "time-window" | "window" => match columns("column", &config.column)?.as_slice() {
            [column] => Ok(IncrementalStrategy::TimeWindow {
                column: column.clone(),
                overlap_seconds: None,
            }),
            _ => Err("the time window has one `column`".to_string()),
        },
        _ => Err(format!(
            "incremental `strategy = \"{strategy}\"` is not one of `append`, `key`, `partition` and `time-window`"
        )),
    }
}

/// Parse a simple duration such as `30m`, `2h` or `1d` into seconds.
fn parse_overlap_seconds(value: &str) -> Option<u64> {
    let value = value.trim();
    let (number, unit) = value.split_at(value.find(|c: char| !c.is_ascii_digit())?);
    let number: u64 = number.parse().ok()?;
    match unit.trim() {
        "s" | "sec" | "secs" => Some(number),
        "m" | "min" | "mins" => Some(number * 60),
        "h" | "hr" | "hrs" => Some(number * 3600),
        "d" | "day" | "days" => Some(number * 86_400),
        _ => None,
    }
}

fn combined_includes(config: &PhloConfig) -> Vec<String> {
    let mut includes: Vec<String> = DEFAULT_INCLUDES.iter().map(|s| s.to_string()).collect();
    includes.extend(config.transform.discovery.include.iter().cloned());
    includes.sort();
    includes.dedup();
    includes
}

fn combined_excludes(config: &PhloConfig) -> Vec<String> {
    let mut excludes: Vec<String> = DEFAULT_EXCLUDES.iter().map(|s| s.to_string()).collect();
    excludes.extend(config.transform.discovery.exclude.iter().cloned());
    excludes.sort();
    excludes.dedup();
    excludes
}

fn build_globset(patterns: &[String]) -> Result<GlobSet, Diagnostic> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| {
                Diagnostic::error(
                    codes::CONFIG_INVALID,
                    format!("invalid glob `{pattern}`: {error}"),
                )
                .with_path("phlo.toml")
            })?;
        builder.add(glob);
    }
    builder.build().map_err(|error| {
        Diagnostic::error(
            codes::CONFIG_INVALID,
            format!("invalid discovery globs: {error}"),
        )
        .with_path("phlo.toml")
    })
}

fn walk_sql_files(
    workspace_root: &Path,
    include: &GlobSet,
    exclude: &GlobSet,
    diagnostics: &mut Vec<Diagnostic>,
    reported_warnings: &mut BTreeSet<String>,
) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in WalkDir::new(workspace_root)
        .follow_links(false)
        .into_iter()
        .filter_entry(should_descend)
    {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                // The walk runs once per include set (models, tests); report
                // each unreadable entry once rather than per pass.
                if reported_warnings.insert(error.to_string()) {
                    diagnostics.push(Diagnostic::warning(
                        codes::PROJECT_FILE_READ,
                        format!("could not read a workspace entry: {error}"),
                    ));
                }
                continue;
            }
        };
        if !entry.file_type().is_file() {
            continue;
        }
        if entry.path().extension().and_then(|ext| ext.to_str()) != Some("sql") {
            continue;
        }
        let Ok(relative) = entry.path().strip_prefix(workspace_root) else {
            continue;
        };
        let relative = relative.to_path_buf();
        let display = display_path(&relative);
        if !include.is_match(&display) || exclude.is_match(&display) {
            continue;
        }
        files.push(relative);
    }
    files.sort();
    files
}

/// The identity a workspace-relative path would produce under the current
/// discovery rules and `phlo.toml`, or `None` when the path is not a model
/// (not a `.sql` file, outside the include globs, excluded, or its root
/// cannot be derived). Used to name models whose files no longer exist —
/// e.g. deleted paths in Git change detection.
pub fn model_id_for_path(workspace_root: &Path, relative_path: &Path) -> Option<ModelId> {
    if relative_path.extension().and_then(|ext| ext.to_str()) != Some("sql") {
        return None;
    }
    let config = read_phlo_config(workspace_root).ok()?;
    let include = build_globset(&combined_includes(&config)).ok()?;
    let exclude = build_globset(&combined_excludes(&config)).ok()?;
    let display = display_path(relative_path);
    if !include.is_match(&display) || exclude.is_match(&display) {
        return None;
    }
    let identity = derive_identity(workspace_root, relative_path, &config).ok()?;
    ModelId::new(identity.namespace, identity.path).ok()
}

fn should_descend(entry: &DirEntry) -> bool {
    if entry.depth() == 0 || !entry.file_type().is_dir() {
        return true;
    }
    !matches!(
        entry.file_name().to_str(),
        Some(".git" | "target" | ".phlo" | "node_modules")
    )
}

/// Discover custom SQL tests from the conventional `tests/**/*.sql` location.
fn load_tests(
    workspace_root: &Path,
    diagnostics: &mut Vec<Diagnostic>,
    walk_warnings: &mut BTreeSet<String>,
) -> Vec<SemanticTest> {
    let include = match build_globset(&TEST_INCLUDES.map(String::from)) {
        Ok(globset) => globset,
        Err(diagnostic) => {
            diagnostics.push(diagnostic);
            return Vec::new();
        }
    };
    let exclude = match build_globset(
        &DEFAULT_EXCLUDES
            .iter()
            .map(|pattern| pattern.to_string())
            .collect::<Vec<_>>(),
    ) {
        Ok(globset) => globset,
        Err(diagnostic) => {
            diagnostics.push(diagnostic);
            return Vec::new();
        }
    };

    let files = walk_sql_files(
        workspace_root,
        &include,
        &exclude,
        diagnostics,
        walk_warnings,
    );
    let mut tests = Vec::with_capacity(files.len());
    for relative_path in files {
        let display = display_path(&relative_path);
        let full_path = workspace_root.join(&relative_path);
        let sql = match std::fs::read_to_string(&full_path) {
            Ok(sql) => sql,
            Err(error) => {
                diagnostics.push(
                    Diagnostic::error(
                        codes::PROJECT_FILE_READ,
                        format!("could not read test: {error}"),
                    )
                    .with_path(display),
                );
                continue;
            }
        };
        let Some(name) = test_name(&relative_path) else {
            diagnostics.push(
                Diagnostic::error(
                    codes::PROJECT_UNRESOLVABLE_PATH,
                    "could not derive a test name from the path",
                )
                .with_path(display),
            );
            continue;
        };
        tests.push(SemanticTest {
            id: TestId::new(name),
            sql,
            origin: ModelOrigin {
                frontend: FrontendKind::Native,
                path: Some(relative_path),
            },
        });
    }
    tests.sort_by(|left, right| left.id.cmp(&right.id));
    tests
}

fn test_name(relative_path: &Path) -> Option<String> {
    let without_extension = relative_path.with_extension("");
    let mut components: Vec<String> = without_extension
        .components()
        .map(|component| component.as_os_str().to_string_lossy().to_string())
        .collect();
    if components.first().map(String::as_str) == Some("tests") {
        components.remove(0);
    } else if is_in_domain(&components, "checks") {
        components.remove(2);
        components.remove(0);
    }
    if components.is_empty() {
        return None;
    }
    Some(components.join("."))
}

/// Discover CSV seeds under the conventional `seeds/` directory.
///
/// Seed names come from the file stem; the CSV content hash becomes the
/// seed's source state so downstream models rebuild when the data changes.
fn load_seeds(
    workspace_root: &Path,
    config: &PhloConfig,
    diagnostics: &mut Vec<Diagnostic>,
) -> Vec<SemanticSeed> {
    let mut seeds = Vec::new();
    let dir = workspace_root.join("seeds");
    if !dir.is_dir() {
        return seeds;
    }
    let mut files = Vec::new();
    for entry in WalkDir::new(&dir).follow_links(false) {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                diagnostics.push(Diagnostic::warning(
                    codes::PROJECT_FILE_READ,
                    format!("could not read a seed entry: {error}"),
                ));
                continue;
            }
        };
        if entry.file_type().is_file()
            && entry.path().extension().and_then(|e| e.to_str()) == Some("csv")
        {
            files.push(entry.path().to_path_buf());
        }
    }
    files.sort();
    let mut seen: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for path in files {
        let relative = match path.strip_prefix(workspace_root) {
            Ok(relative) => relative.to_path_buf(),
            Err(_) => path.clone(),
        };
        let display = display_path(&relative);
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => {
                diagnostics.push(
                    Diagnostic::error(
                        codes::PROJECT_FILE_READ,
                        format!("could not read seed: {error}"),
                    )
                    .with_path(display),
                );
                continue;
            }
        };
        if !seen.insert(stem.to_string()) {
            diagnostics.push(
                Diagnostic::error(
                    codes::PROJECT_SEED_NAME_COLLISION,
                    format!("seed name `{stem}` is ambiguous across seeds/**"),
                )
                .with_path(display),
            );
            continue;
        }
        seeds.push(SemanticSeed {
            name: stem.to_string(),
            path: relative,
            schema: config
                .seed
                .get(stem)
                .and_then(|seed| seed.schema.clone())
                .or_else(|| config.seeds.schema.clone()),
            content_hash: crate::version::sha256_bytes_hex(&bytes),
            columns: seed_columns(&bytes),
        });
    }
    seeds
}

/// The CSV header row, split on commas with surrounding quotes trimmed.
/// (Quoted commas inside header names are not split — seed headers are
/// simple identifiers in practice.)
fn seed_columns(bytes: &[u8]) -> Vec<String> {
    let header = match bytes.iter().position(|b| *b == b'\n' || *b == b'\r') {
        Some(end) => &bytes[..end],
        None => bytes,
    };
    let text = String::from_utf8_lossy(header);
    text.split(',')
        .map(|column| column.trim().trim_matches('"').to_string())
        .filter(|column| !column.is_empty())
        .collect()
}

struct RootInfo {
    strategy: RootNamespaceStrategy,
    kind: RootKind,
}

struct DerivedFile {
    relative_path: PathBuf,
    identity: DerivedIdentity,
}

#[derive(Debug)]
struct DerivedIdentity {
    namespace: Namespace,
    /// Namespace-relative logical path.
    path: Vec<String>,
    root_dir: PathBuf,
    root_strategy: RootNamespaceStrategy,
    root_relative: Vec<String>,
    kind: RootKind,
    /// The `<name>` of `domains/<name>/transform/`.
    domain: Option<String>,
    root_config: TransformRootConfig,
}

fn derive_identity(
    workspace_root: &Path,
    relative_path: &Path,
    config: &PhloConfig,
) -> Result<DerivedIdentity, Diagnostic> {
    let mut components: Vec<String> = relative_path
        .components()
        .map(|component| component.as_os_str().to_string_lossy().to_string())
        .collect();
    let filename = components
        .pop()
        .ok_or_else(|| unresolvable(relative_path, "empty path"))?;
    let stem = Path::new(&filename)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| unresolvable(relative_path, "file name has no stem"))?
        .to_string();
    let directories = components;

    let transforms_index = directories
        .iter()
        .position(|segment| segment == "transforms");
    let derived = match transforms_index {
        _ if is_in_domain(&directories, "transform") => {
            derive_from_domain(relative_path, &directories, &stem)?
        }
        Some(0) => derive_from_global_root(relative_path, &directories, &stem, config)?,
        Some(index) => derive_from_named_root(relative_path, &directories, index, &stem)?,
        None => derive_from_configured_root(workspace_root, relative_path, &directories, &stem)?,
    };

    // A local transform.toml may override the namespace for the subtree and
    // supplies root/folder configuration for materialisation metadata.
    let root_config = read_root_config(workspace_root, &derived.namespace_dir)?;
    let mut namespace = derived.namespace;
    let mut path = derived.path;
    let mut root_strategy = derived.root_strategy;
    if let Some(override_namespace) = &root_config.namespace {
        namespace = validate_namespace(override_namespace, relative_path)?;
        if derived.kind == RootKind::Domain {
            // The whole domain shares the namespace, so its folders are part of the names.
            path = derived.root_relative.clone();
            root_strategy = RootNamespaceStrategy::Fixed(namespace.clone());
        }
    }

    let root_strategy = match &root_strategy {
        // A fixed root's namespace is whatever applies to it after override.
        RootNamespaceStrategy::Fixed(_) => RootNamespaceStrategy::Fixed(namespace.clone()),
        RootNamespaceStrategy::FirstSegment => RootNamespaceStrategy::FirstSegment,
    };

    Ok(DerivedIdentity {
        namespace,
        path,
        root_dir: derived.root_dir,
        root_strategy,
        root_relative: derived.root_relative,
        kind: derived.kind,
        domain: derived.domain,
        root_config,
    })
}

/// Whether a path is in `domains/<name>/<part>/`.
fn is_in_domain(directories: &[String], part: &str) -> bool {
    matches!(directories, [domains, _, found, ..] if domains == "domains" && found == part)
}

struct RawDerived {
    namespace: Namespace,
    path: Vec<String>,
    root_dir: PathBuf,
    root_strategy: RootNamespaceStrategy,
    root_relative: Vec<String>,
    namespace_dir: PathBuf,
    kind: RootKind,
    domain: Option<String>,
}

/// A file in `domains/<name>/transform/`. A folder in it supplies the namespace, as
/// in `transforms/`, so `domains/shop/transform/gold/sales.sql` is `gold.sales`; a file
/// directly inside takes the domain's name. Several domains can share a namespace.
fn derive_from_domain(
    relative_path: &Path,
    directories: &[String],
    stem: &str,
) -> Result<RawDerived, Diagnostic> {
    let domain = &directories[1];
    let namespace = validate_namespace(directories.get(3).unwrap_or(domain), relative_path)?;
    let root_dir: PathBuf = directories[..3].iter().collect();
    let mut root_relative = directories[3..].to_vec();
    root_relative.push(stem.to_string());
    let path = if root_relative.len() > 1 {
        root_relative[1..].to_vec()
    } else {
        root_relative.clone()
    };
    Ok(RawDerived {
        namespace,
        path,
        root_dir: root_dir.clone(),
        root_strategy: RootNamespaceStrategy::FirstSegment,
        root_relative,
        namespace_dir: root_dir,
        kind: RootKind::Domain,
        domain: Some(domain.clone()),
    })
}

fn derive_from_global_root(
    relative_path: &Path,
    directories: &[String],
    stem: &str,
    config: &PhloConfig,
) -> Result<RawDerived, Diagnostic> {
    let root_dir = PathBuf::from("transforms");
    if directories.len() >= 2 {
        let namespace = validate_namespace(&directories[1], relative_path)?;
        let mut path = directories[2..].to_vec();
        path.push(stem.to_string());
        let mut root_relative = directories[1..].to_vec();
        root_relative.push(stem.to_string());
        Ok(RawDerived {
            namespace,
            path,
            root_dir: root_dir.clone(),
            root_strategy: RootNamespaceStrategy::FirstSegment,
            root_relative,
            namespace_dir: root_dir.join(&directories[1]),
            kind: RootKind::GlobalTransforms,
            domain: None,
        })
    } else {
        // Files directly inside `transforms/` use the configured default
        // namespace, or `default` when none is set.
        let namespace = config
            .transform
            .default_namespace
            .as_deref()
            .unwrap_or("default");
        let namespace = validate_namespace(namespace, relative_path)?;
        Ok(RawDerived {
            namespace,
            path: vec![stem.to_string()],
            root_dir: root_dir.clone(),
            root_strategy: RootNamespaceStrategy::FirstSegment,
            root_relative: vec![stem.to_string()],
            namespace_dir: root_dir,
            kind: RootKind::GlobalTransforms,
            domain: None,
        })
    }
}

fn derive_from_named_root(
    relative_path: &Path,
    directories: &[String],
    transforms_index: usize,
    stem: &str,
) -> Result<RawDerived, Diagnostic> {
    let namespace = validate_namespace(&directories[transforms_index - 1], relative_path)?;
    let root_dir = PathBuf::from(directories[..=transforms_index].join("/"));
    let mut path = directories[transforms_index + 1..].to_vec();
    path.push(stem.to_string());
    Ok(RawDerived {
        namespace: namespace.clone(),
        path: path.clone(),
        root_dir: root_dir.clone(),
        root_strategy: RootNamespaceStrategy::Fixed(namespace),
        root_relative: path,
        namespace_dir: root_dir,
        kind: RootKind::Custom,
        domain: None,
    })
}

/// Fallback for configured roots that do not contain a `transforms` segment.
/// The nearest ancestor directory containing a `transform.toml` defines the
/// root and namespace.
fn derive_from_configured_root(
    workspace_root: &Path,
    relative_path: &Path,
    directories: &[String],
    stem: &str,
) -> Result<RawDerived, Diagnostic> {
    for index in (0..directories.len()).rev() {
        let candidate: PathBuf = directories[..=index].iter().collect();
        if workspace_root
            .join(&candidate)
            .join("transform.toml")
            .is_file()
        {
            let configured = read_root_config(workspace_root, &candidate)
                .map_err(|_| unresolvable(relative_path, "invalid transform.toml"))?;
            let namespace = configured
                .namespace
                .as_deref()
                .unwrap_or(&directories[index]);
            let namespace = validate_namespace(namespace, relative_path)?;
            let mut path = directories[index + 1..].to_vec();
            path.push(stem.to_string());
            return Ok(RawDerived {
                namespace: namespace.clone(),
                path: path.clone(),
                root_dir: candidate.clone(),
                root_strategy: RootNamespaceStrategy::Fixed(namespace),
                root_relative: path,
                namespace_dir: candidate,
                kind: RootKind::Custom,
                domain: None,
            });
        }
    }
    Err(unresolvable(
        relative_path,
        "no transform root could be derived from the path",
    ))
}

fn validate_namespace(value: &str, relative_path: &Path) -> Result<Namespace, Diagnostic> {
    let valid = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if valid {
        Ok(Namespace::new(value))
    } else {
        Err(Diagnostic::error(
            codes::CONFIG_INVALID,
            format!("`{value}` is not a valid namespace"),
        )
        .with_path(display_path(relative_path)))
    }
}

fn detect_duplicate_namespaces(
    roots: &BTreeMap<PathBuf, RootInfo>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut by_namespace: BTreeMap<String, Vec<&PathBuf>> = BTreeMap::new();
    for (path, info) in roots {
        if let RootNamespaceStrategy::Fixed(namespace) = &info.strategy {
            by_namespace
                .entry(namespace.to_string())
                .or_default()
                .push(path);
        }
    }
    for (namespace, paths) in by_namespace {
        if paths.len() > 1 {
            diagnostics.push(
                Diagnostic::error(
                    codes::PROJECT_DUPLICATE_NAMESPACE,
                    format!("duplicate transform namespace `{namespace}`"),
                )
                .with_labels(paths.iter().map(|path| display_path(path)))
                .with_help("give each transform root a distinct namespace or remove the override"),
            );
        }
    }
}

fn lower_model(
    workspace_root: &Path,
    file: &DerivedFile,
    root_ids: &BTreeMap<PathBuf, TransformRootId>,
    defaults: &WorkspaceDefaults,
) -> Result<Option<SemanticModel>, Diagnostic> {
    let display = display_path(&file.relative_path);
    let full_path = workspace_root.join(&file.relative_path);
    let sql = std::fs::read_to_string(&full_path).map_err(|error| {
        Diagnostic::error(
            codes::PROJECT_FILE_READ,
            format!("could not read model: {error}"),
        )
        .with_path(display.clone())
    })?;

    let directives = parse_directives(&sql);
    let config = effective_config(&file.identity, &directives, defaults);

    let derived_id = ModelId::new(file.identity.namespace.clone(), file.identity.path.clone());
    let id = match directives.pinned_id.as_deref() {
        Some(raw) => match ModelId::parse(raw) {
            Ok(pinned) => pinned,
            Err(_) => match derived_id {
                Ok(id) => id,
                Err(error) => {
                    return Err(invalid_identity(&display, &error));
                }
            },
        },
        None => match derived_id {
            Ok(id) => id,
            Err(error) => return Err(invalid_identity(&display, &error)),
        },
    };

    let root_id = root_ids[&file.identity.root_dir];
    Ok(Some(SemanticModel {
        id,
        namespace: file.identity.namespace.clone(),
        path: file.identity.path.clone(),
        root: Some(RootRef {
            id: root_id,
            relative_path: file.identity.root_relative.clone(),
        }),
        sql,
        directives,
        config,
        domain: file.identity.domain.clone(),
        contract: None,
        origin: ModelOrigin {
            frontend: FrontendKind::Native,
            path: Some(file.relative_path.clone()),
        },
    }))
}

/// Apply workspace → root → folder → model precedence to produce the
/// effective configuration.
fn effective_config(
    identity: &DerivedIdentity,
    directives: &phlo_transform_sql::Directives,
    defaults: &WorkspaceDefaults,
) -> ModelConfig {
    let folder = folder_config_for(&identity.root_config, &identity.root_relative);

    let mut materialization = defaults.materialization;
    for configured in [
        identity.root_config.materialized,
        folder.and_then(|folder| folder.materialized),
        directives.materialization,
    ]
    .into_iter()
    .flatten()
    {
        materialization = configured;
    }

    let mut tags = identity.root_config.tags.clone();
    if let Some(folder) = folder {
        tags.extend(folder.tags.iter().cloned());
    }
    tags.extend(directives.tags.iter().cloned());
    tags.sort();
    tags.dedup();

    let owner = directives
        .owner
        .clone()
        .or_else(|| folder.and_then(|folder| folder.owner.clone()))
        .or_else(|| identity.root_config.owner.clone());

    let schema = folder.and_then(|folder| folder.schema.clone());

    ModelConfig {
        materialization,
        tags,
        owner,
        schema,
        incremental: directives.incremental.clone(),
        diff: None,
    }
}

/// Find the deepest configured folder that contains the model path.
fn folder_config_for<'a>(
    root_config: &'a TransformRootConfig,
    root_relative: &[String],
) -> Option<&'a FolderConfig> {
    let directories = &root_relative[..root_relative.len().saturating_sub(1)];
    let directory_parts: Vec<&str> = directories.iter().map(String::as_str).collect();
    let mut best: Option<(usize, &'a FolderConfig)> = None;
    for (key, config) in &root_config.folder {
        let parts: Vec<&str> = key.split('/').filter(|part| !part.is_empty()).collect();
        if directory_parts.starts_with(&parts)
            && best
                .map(|(best_len, _)| parts.len() > best_len)
                .unwrap_or(true)
        {
            best = Some((parts.len(), config));
        }
    }
    best.map(|(_, config)| config)
}

fn invalid_identity(path: &str, error: &IdentityError) -> Diagnostic {
    Diagnostic::error(
        codes::PROJECT_INVALID_MODEL_ID,
        format!("could not derive a valid model id: {error}"),
    )
    .with_path(path.to_string())
}

fn unresolvable(relative_path: &Path, reason: &str) -> Diagnostic {
    Diagnostic::error(
        codes::PROJECT_UNRESOLVABLE_PATH,
        format!("could not derive a transform root: {reason}"),
    )
    .with_path(display_path(relative_path))
}

fn display_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(path: &str) -> DerivedIdentity {
        derive_identity(
            Path::new("/does-not-exist"),
            Path::new(path),
            &PhloConfig::default(),
        )
        .unwrap_or_else(|_| panic!("{path} should derive"))
    }

    fn namespace_and_path(path: &str) -> (String, Vec<String>) {
        let identity = identity(path);
        (identity.namespace.to_string(), identity.path)
    }

    #[test]
    fn global_root_uses_first_segment_namespace() {
        assert_eq!(
            namespace_and_path("transforms/shared/dimensions/date.sql"),
            (
                "shared".to_string(),
                vec!["dimensions".to_string(), "date".to_string()]
            )
        );
    }

    #[test]
    fn domain_root_uses_domain_name() {
        let identity = identity("domains/assay/transform/raw.sql");
        assert_eq!(identity.namespace.to_string(), "assay");
        assert_eq!(identity.path, vec!["raw"]);
        assert_eq!(identity.domain.as_deref(), Some("assay"));
        assert_eq!(identity.root_dir, PathBuf::from("domains/assay/transform"));
        assert_eq!(identity.kind, RootKind::Domain);
    }

    #[test]
    fn domain_folder_supplies_the_namespace_and_keeps_the_domain() {
        for domain in ["shop", "finance"] {
            let identity = identity(&format!("domains/{domain}/transform/gold/{domain}.sql"));
            assert_eq!(identity.namespace.to_string(), "gold");
            assert_eq!(identity.path, vec![domain]);
            assert_eq!(identity.domain.as_deref(), Some(domain));
        }
    }

    #[test]
    fn test_names_say_the_domain() {
        for (path, name) in [
            ("tests/agree.sql", "agree"),
            ("domains/shop/checks/agree.sql", "shop.agree"),
            (
                "tests/domains/shop/checks/agree.sql",
                "domains.shop.checks.agree",
            ),
        ] {
            assert_eq!(test_name(Path::new(path)).as_deref(), Some(name));
        }
    }

    #[test]
    fn custom_root_with_transforms_is_supported() {
        let identity = identity("domains/assay/transforms/raw.sql");
        assert_eq!(identity.namespace.to_string(), "assay");
        assert_eq!(identity.path, vec!["raw"]);
        assert_eq!(identity.kind, RootKind::Custom);
    }

    #[test]
    fn top_level_file_uses_default_namespace() {
        assert_eq!(
            namespace_and_path("transforms/top.sql"),
            ("default".to_string(), vec!["top".to_string()])
        );
    }

    #[test]
    fn path_without_a_transform_root_is_unresolvable() {
        let error = derive_identity(
            Path::new("/does-not-exist"),
            Path::new("somewhere/random.sql"),
            &PhloConfig::default(),
        )
        .expect_err("no root");
        assert_eq!(error.code, codes::PROJECT_UNRESOLVABLE_PATH);
    }
}
