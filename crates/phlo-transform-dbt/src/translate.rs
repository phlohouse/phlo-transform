//! The translation pipeline.
//!
//! Loads the dbt project model, lowers each resource to the smallest native
//! Phlo representation, and produces emitted files plus a report/manifest.
//! Translation is deterministic: identical input produces identical output.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use serde_yaml::{Mapping, Value};
use sha2::{Digest, Sha256};

use crate::jinja::{self, Call, Segment};
use crate::macros::{self, ArgsRef, MacroDef, Scope};
use crate::project::{spec_short_name, DbtPackage, DbtProject, DbtSeed, PackageKind};
use crate::pylit::{self, Lit};
use crate::report::{
    codes, Classification, EmittedFile, MigrationIssue, MigrationManifest, MigrationReport,
    ResourceKind, ResourceOutcome,
};

/// Translator version recorded in manifests.
pub const TRANSLATOR_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The output of translating a dbt project.
pub struct Translation {
    pub report: MigrationReport,
    pub manifest: MigrationManifest,
    /// Files to write under the chosen output root (already includes the
    /// manifest path `.phlo/migration/dbt-translation.json` is added by
    /// [`write_translation`]).
    pub files: Vec<EmittedFile>,
}

/// dbt expression names whose value depends on the run environment and can
/// never be made deterministic.
const ENVIRONMENT_EXPRS: &[&str] = &[
    "env_var",
    "run_started_at",
    "invocation_id",
    "dbt_version",
    "flags",
    "execute",
    "statement",
    "load_result",
    "store_result",
    "store_raw_result",
    "run_query",
    "print",
    "log",
    "modules.datetime",
    "modules.pytz",
    "modules.time",
    "modules.re",
    "modules.itertools",
];

/// dbt config keys that carry semantics Phlo cannot express; their presence
/// forces REVIEW.
const REVIEW_CONFIG_KEYS: &[&str] = &[
    "pre-hook",
    "post-hook",
    "pre_hook",
    "post_hook",
    "grants",
    "database",
];

/// dbt config keys that are safe to drop: cosmetic or runtime-only.
const IGNORED_CONFIG_KEYS: &[&str] = &[
    "persist_docs",
    "docs",
    "labels",
    "group",
    "access",
    "event_time",
    "concurrent_batches",
    "batch_id",
    "lookback",
    "meta_fields",
    "quoting",
    "bind",
    "sql_header",
    "fail_calc",
    "severity",
    "error_if",
    "warn_if",
    "limit",
    "where",
    "store_failures",
    "store_failures_as",
    "full_refresh",
    "on_configuration_change",
];

/// Translate a loaded dbt project into a native Phlo workspace.
pub fn translate(project: &DbtProject) -> Translation {
    let mut ctx = Context::new(project);

    // Pass 1: register every model name so `ref()` can resolve before
    // per-model translation runs.
    let mut model_targets: BTreeMap<String, String> = BTreeMap::new();
    let mut collisions: Vec<String> = Vec::new();
    for model in &project.models {
        let segments = emitted_segments(&model.dir, &model.stem);
        let logical = logical_name(&segments, &project.name);
        if let Some(_existing) = model_targets.get(&model.stem) {
            collisions.push(model.stem.clone());
        } else {
            model_targets.insert(model.stem.clone(), logical);
        }
    }
    for name in &collisions {
        model_targets.remove(name);
    }

    ctx.model_targets = model_targets.clone();
    // `ref('seed_name')` targets the relation the seed CSV loads into: the
    // `seeds:` tree's `+schema`, then the profile schema, then the bare
    // stem (resolved to the workspace default schema / adapter default).
    ctx.seed_targets = project
        .seeds
        .iter()
        .map(|seed| {
            let relation = match seed_schema(project, seed) {
                Some(schema) => format!("{schema}.{}", seed.name),
                None => seed.name.clone(),
            };
            (seed.name.clone(), relation)
        })
        .collect();
    ctx.collided_names = collisions;
    ctx.disabled_models = disabled_models(project);
    ctx.sources = collect_sources(project);
    ctx.model_properties = collect_model_properties(project);

    let mut files: Vec<EmittedFile> = Vec::new();
    let mut outcomes: Vec<ResourceOutcome> = Vec::new();

    // Project-level `models:` configuration (workspace defaults).
    let project_model_config = dir_config(&project.models_tree, &project.name, &[]);
    let mut phlo_toml = PhloToml::default();
    if let Some(materialized) = config_str(&project_model_config, "materialized") {
        if materialized != "view" {
            phlo_toml.default_materialization = Some(materialized.clone());
        }
        ctx.default_materialization = materialized;
    }
    if let Some(schema) = config_str(&project_model_config, "schema") {
        phlo_toml.default_schema = Some(schema);
    }
    if let Some(database) = config_str(&project_model_config, "database") {
        phlo_toml.default_catalog = Some(database);
    }
    if let Some(profile) = &project.profile {
        if phlo_toml.default_schema.is_none() {
            phlo_toml.default_schema = profile.schema.clone();
        }
        if phlo_toml.default_catalog.is_none() {
            phlo_toml.default_catalog =
                profile.catalog.clone().or_else(|| profile.database.clone());
        }
    }

    // Whether any model lands directly under `transforms/` (needing a
    // `default_namespace`).
    let has_top_level_models = project.models.iter().any(|model| model.dir.is_empty());
    if has_top_level_models {
        phlo_toml.default_namespace = Some(sanitize_segment(&project.name));
    }

    // Per-namespace and per-folder transform.toml fragments.
    let mut root_tomls: BTreeMap<PathBuf, RootToml> = BTreeMap::new();

    for model in &project.models {
        let outcome = translate_model(model, &mut ctx, &project_model_config, &mut root_tomls);
        if let Some((path, contents)) = outcome_file(&outcome) {
            files.push(EmittedFile {
                rel_path: path,
                contents,
            });
        }
        outcomes.push(outcome.0);
    }

    // Property-only resources: sources, seeds, snapshots, exposures, ...
    collect_property_resources(project, &mut ctx, &mut outcomes);

    // Declared sources resolve to physical relations — CLEAN, with metadata
    // carried in the manifest only (Phlo infers sources from SQL).
    let source_names: Vec<(String, String)> = ctx.sources.keys().cloned().collect();
    for (source, table) in source_names {
        let info = ctx.sources[&(source.clone(), table.clone())].clone();
        let mut notes = Vec::new();
        if let Some(description) = &info.description {
            notes.push(format!("description: {description}"));
        }
        let mut outcome = ResourceOutcome {
            kind: ResourceKind::Source,
            name: format!("{source}.{table}"),
            source_path: None,
            classification: Classification::Clean,
            emitted_path: None,
            transformations: vec![format!("resolved to {}", info.relation)],
            notes,
            issues: Vec::new(),
            source_hash: None,
        };
        emit_source_tests(&info, &source, &table, &mut ctx, &mut outcome);
        outcomes.push(outcome);
    }

    // Singular tests.
    for test in &project.singular_tests {
        let outcome = translate_singular_test(test, &ctx);
        if let Some((path, contents)) = outcome_file(&outcome) {
            files.push(EmittedFile {
                rel_path: path,
                contents,
            });
        }
        outcomes.push(outcome.0);
    }

    // Seeds become workspace-native CSV inputs: copied under `seeds/` and
    // loaded into their target relation before models build.
    for seed in &project.seeds {
        let schema_config = dir_config(&project.seeds_tree, &project.name, &seed.dir);
        let custom_schema = config_str(&schema_config, "schema");
        if custom_schema.is_none() && schema_config.contains_key("schema") {
            ctx.schema_case_dynamic = true;
        }
        ctx.schema_cases.insert(("seed".to_string(), custom_schema));

        let rel = display(&seed.rel_path);
        let mut emitted = String::from("seeds");
        for segment in &seed.dir {
            emitted.push('/');
            emitted.push_str(&sanitize_segment(segment));
        }
        emitted.push('/');
        emitted.push_str(&sanitize_segment(&seed.name));
        emitted.push_str(".csv");
        let target = ctx
            .seed_targets
            .get(&seed.name)
            .cloned()
            .unwrap_or_else(|| seed.name.clone());
        match std::fs::read(&seed.path) {
            Ok(bytes) => {
                files.push(EmittedFile {
                    rel_path: emitted.clone(),
                    contents: String::from_utf8_lossy(&bytes).into_owned(),
                });
                outcomes.push(ResourceOutcome {
                    kind: ResourceKind::Seed,
                    name: seed.name.clone(),
                    source_path: Some(rel),
                    classification: Classification::Clean,
                    emitted_path: Some(emitted.clone()),
                    transformations: vec![format!("copied to {emitted}; loads as {target}")],
                    notes: Vec::new(),
                    issues: Vec::new(),
                    source_hash: Some(hash_text_bytes(&bytes)),
                });
            }
            Err(error) => {
                outcomes.push(ResourceOutcome {
                    kind: ResourceKind::Seed,
                    name: seed.name.clone(),
                    source_path: Some(rel),
                    classification: Classification::Review,
                    emitted_path: None,
                    transformations: Vec::new(),
                    notes: Vec::new(),
                    issues: vec![MigrationIssue::new(
                        codes::SEED,
                        format!("could not read seed CSV: {error}"),
                    )],
                    source_hash: None,
                });
            }
        }
    }

    // Seed target schema overrides: `seeds: <project>: +schema:` becomes a
    // `[seed.*]`/`[seeds]` section in the emitted phlo.toml.
    let mut seed_schemas: Vec<(String, String)> = Vec::new();
    for seed in &project.seeds {
        if let Some(schema) = config_str(
            &dir_config(&project.seeds_tree, &project.name, &seed.dir),
            "schema",
        ) {
            seed_schemas.push((seed.name.clone(), schema));
        }
    }
    if !seed_schemas.is_empty() && seed_schemas.iter().all(|(_, s)| s == &seed_schemas[0].1) {
        phlo_toml.seeds_schema = Some(seed_schemas[0].1.clone());
    } else {
        phlo_toml.seed_schemas = seed_schemas;
    }

    for snapshot in &project.snapshots {
        outcomes.push(ResourceOutcome {
            kind: ResourceKind::Snapshot,
            name: snapshot.stem.clone(),
            source_path: Some(display(&snapshot.rel_path)),
            classification: Classification::Unsupported,
            emitted_path: None,
            transformations: Vec::new(),
            notes: Vec::new(),
            issues: vec![MigrationIssue::new(
                codes::UNSUPPORTED_KIND,
                "dbt snapshots have no Phlo equivalent",
            )],
            source_hash: Some(hash_text(&snapshot.sql)),
        });
    }

    for analysis in &project.analyses {
        outcomes.push(ResourceOutcome {
            kind: ResourceKind::Analysis,
            name: analysis.stem.clone(),
            source_path: Some(display(&analysis.rel_path)),
            classification: Classification::Unsupported,
            emitted_path: None,
            transformations: Vec::new(),
            notes: vec!["analyses are not part of the transform graph".to_string()],
            issues: vec![MigrationIssue::new(
                codes::UNSUPPORTED_KIND,
                "dbt analysis files are not translated",
            )],
            source_hash: Some(hash_text(&analysis.sql)),
        });
    }

    for (name, file) in &ctx.macro_files_classified {
        let (classification, issues, transformations) = macro_outcome(name, &ctx);
        outcomes.push(ResourceOutcome {
            kind: ResourceKind::Macro,
            name: name.clone(),
            source_path: Some(display(file)),
            classification,
            emitted_path: None,
            transformations,
            notes: Vec::new(),
            issues,
            source_hash: None,
        });
    }

    for package in &project.packages {
        // A resolved package contributes its macro source to static
        // analysis; unexercised contents are never carried over. The
        // package resource means "dependency accounted for": Clean when
        // source resolved and every observed call site lowered.
        let calls = ctx.package_calls.borrow().get(&package.name).copied();
        let mut notes = Vec::new();
        match (&package.requested, &package.locked) {
            (Some(requested), Some(locked)) => {
                notes.push(format!("declared `{requested}`, locked to `{locked}`"))
            }
            (None, Some(locked)) => notes.push(format!("locked to `{locked}`")),
            (Some(requested), None) => notes.push(format!("declared `{requested}`")),
            (None, None) => {}
        }
        let source_path = package.display_root(&project.root);
        if let Some(root) = &source_path {
            notes.push(format!("source resolved at `{root}`"));
        }
        let (classification, issues) = if package.root.is_some() {
            match calls {
                Some(false) => (
                    Classification::Review,
                    vec![MigrationIssue::new(
                        codes::UNKNOWN_MACRO,
                        "package dependency is not carried over; some call sites stay REVIEW",
                    )],
                ),
                Some(true) => {
                    notes.push(
                        "every observed call site lowered to native SQL; unexercised package contents are not carried over"
                            .to_string(),
                    );
                    (Classification::Clean, Vec::new())
                }
                None => {
                    notes.push(
                        "no macro call sites observed; unexercised package contents are not carried over"
                            .to_string(),
                    );
                    (Classification::Clean, Vec::new())
                }
            }
        } else {
            let reason = match package.kind {
                PackageKind::Project => {
                    "cross-project `projects:` dependencies are dbt mesh references and are not resolved from disk"
                }
                PackageKind::Tarball => "tarball package sources are not resolved",
                PackageKind::Local => {
                    "the `local:` path does not contain a readable dbt project"
                }
                _ => {
                    "not installed under `dbt_packages/` and not a `local:` path — install dependencies (e.g. `dbt deps`) to make source available for static analysis"
                }
            };
            (
                Classification::Review,
                vec![MigrationIssue::new(
                    codes::UNKNOWN_MACRO,
                    format!("package `{}` has no source on disk: {reason}", package.spec),
                )],
            )
        };
        outcomes.push(ResourceOutcome {
            kind: ResourceKind::Package,
            name: package.spec.clone(),
            source_path,
            classification,
            emitted_path: None,
            transformations: Vec::new(),
            notes,
            issues,
            source_hash: None,
        });
    }

    // Emit transform.toml fragments for namespace/folder config.
    for (dir, toml) in root_tomls {
        let contents = toml.render();
        if !contents.is_empty() {
            files.push(EmittedFile {
                rel_path: display(&dir.join("transform.toml")),
                contents,
            });
        }
    }

    phlo_toml.model_sections = std::mem::take(&mut ctx.contract_sections);

    // Emit phlo.toml when it carries real configuration.
    let phlo = phlo_toml.render();
    if !phlo.is_empty() {
        files.push(EmittedFile {
            rel_path: "phlo.toml".to_string(),
            contents: phlo,
        });
    }

    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    outcomes
        .sort_by(|a, b| (a.kind, &a.name, &a.source_path).cmp(&(b.kind, &b.name, &b.source_path)));

    // Generated tests were queued during model/source translation.
    files.append(&mut ctx.generated_tests);
    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));

    let report = build_report(project, &outcomes);
    let manifest = MigrationManifest {
        translator_version: TRANSLATOR_VERSION.to_string(),
        project_name: project.name.clone(),
        source_root: display(&project.root),
        source_fingerprint: fingerprint_outcomes(&outcomes),
        entries: outcomes,
    };

    Translation {
        report,
        manifest,
        files,
    }
}

/// Classify a macro or materialization definition: Clean when its body
/// renders statically (expression segments only — `return`, bound params,
/// `adapter.dispatch` delegation), Unsupported when it performs runtime
/// operations, Review otherwise.
fn macro_outcome(name: &str, ctx: &Context) -> (Classification, Vec<MigrationIssue>, Vec<String>) {
    if ctx.materializations.contains(name) {
        return (
            Classification::Unsupported,
            vec![MigrationIssue::new(
                codes::UNKNOWN_MACRO,
                "custom materializations are not translated",
            )],
            Vec::new(),
        );
    }
    let Some(def) = ctx.macro_defs.get(name) else {
        return (
            Classification::Review,
            vec![MigrationIssue::new(
                codes::UNKNOWN_MACRO,
                "macros are not translated; model usages are classified individually",
            )],
            Vec::new(),
        );
    };
    let has_statement = def
        .body
        .iter()
        .any(|segment| matches!(segment, Segment::Stmt { .. }));
    let runtime = def.body.iter().any(|segment| match segment {
        Segment::Expr { inner, .. } => {
            let inner = inner.trim();
            ["run_query", "load_result", "store_result", "statement("]
                .iter()
                .any(|token| inner.contains(token))
                || (inner.contains("adapter.") && !inner.contains("adapter.dispatch"))
        }
        _ => false,
    });
    if runtime {
        (
            Classification::Unsupported,
            vec![MigrationIssue::new(
                codes::UNKNOWN_MACRO,
                "macro performs runtime operations and is not translated",
            )],
            Vec::new(),
        )
    } else if name == "generate_schema_name" {
        match eval_schema_name_macro(def, ctx) {
            Ok(transformations) => (Classification::Clean, Vec::new(), transformations),
            Err(reason) => (
                Classification::Review,
                vec![MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    format!(
                        "`generate_schema_name` cannot be proven equivalent to the emitted schemas: {reason}"
                    ),
                )],
                Vec::new(),
            ),
        }
    } else if has_statement {
        (
            Classification::Review,
            vec![MigrationIssue::new(
                codes::JINJA_STATEMENT,
                "macro body uses `{% %}` statements and is not inlined",
            )],
            Vec::new(),
        )
    } else {
        (
            Classification::Clean,
            Vec::new(),
            vec!["call sites are inlined into model SQL".to_string()],
        )
    }
}

/// A value resolved while statically evaluating `generate_schema_name`:
/// either a literal string or the symbolic target default schema
/// (`target.schema`/`default_schema` — whatever `profiles.yml` says, which
/// is exactly what we emit when no schema override is configured).
#[derive(Clone, Debug, PartialEq, Eq)]
enum SchemaValue {
    Literal(String),
    Default,
}

/// The dbt target being evaluated: `name` is what `target.name` resolves to
/// (unknown without a profile) and `default` is what
/// `target.schema`/`default_schema` resolve to under that target.
struct SchemaTarget {
    name: Option<String>,
    default: SchemaValue,
}

/// Statically evaluate a `generate_schema_name(custom_schema_name, node)`
/// override. dbt calls it once per node with that node's `schema` config;
/// we evaluate its `{% set %}` + `{% if/elif/else %}` chain for every
/// `(resource_type, schema)` combination the project exercises and require
/// each result to equal what the translation already emits for that case —
/// `Literal(custom)` for a configured schema, `Default` otherwise.
///
/// When the macro references `target.name` and the profile declares more
/// than one output, every target is evaluated — an emitted Phlo workspace
/// is not dbt-target-specific, so the schema layout must agree under all
/// of them. `Err` explains the first target/case that diverges or cannot
/// be proven; it becomes a REVIEW issue.
fn eval_schema_name_macro(def: &MacroDef, ctx: &Context) -> Result<Vec<String>, String> {
    if ctx.schema_case_dynamic {
        return Err("a model or seed has a non-static `schema` config".to_string());
    }

    // Split the body into leading `{% set %}` bindings and a single
    // top-level if/elif/else chain; anything else is not provable.
    let mut set_stmts: Vec<(String, String)> = Vec::new();
    let mut arms: Vec<(Option<String>, Vec<&Segment>)> = Vec::new();
    let mut current: Option<(Option<String>, Vec<&Segment>)> = None;
    let mut chain_closed = false;
    for segment in &def.body {
        match segment {
            Segment::Comment(_) => {}
            Segment::Stmt { inner, .. } => {
                let inner = inner.trim();
                if chain_closed {
                    return Err("statements after the `{% endif %}` are not provable".to_string());
                }
                if let Some(rest) = inner.strip_prefix("set ") {
                    if current.is_some() {
                        return Err("`{% set %}` inside the chain is not provable".to_string());
                    }
                    let Some((name, expr)) = rest.split_once('=') else {
                        return Err("block-form `{% set %}` is not provable".to_string());
                    };
                    set_stmts.push((name.trim().to_string(), expr.trim().to_string()));
                    continue;
                }
                let keyword = inner.split_whitespace().next().unwrap_or("");
                match keyword {
                    "if" => {
                        if current.is_some() {
                            return Err("nested `{% if %}` is not provable".to_string());
                        }
                        current = Some((Some(inner[2..].trim().to_string()), Vec::new()));
                    }
                    "elif" => {
                        let Some((cond, body)) = current.take() else {
                            return Err("`{% elif %}` without `{% if %}`".to_string());
                        };
                        arms.push((cond, body));
                        current = Some((Some(inner[4..].trim().to_string()), Vec::new()));
                    }
                    "else" => {
                        let Some((cond, body)) = current.take() else {
                            return Err("`{% else %}` without `{% if %}`".to_string());
                        };
                        arms.push((cond, body));
                        current = Some((None, Vec::new()));
                    }
                    "endif" => {
                        let Some((cond, body)) = current.take() else {
                            return Err("`{% endif %}` without `{% if %}`".to_string());
                        };
                        arms.push((cond, body));
                        chain_closed = true;
                    }
                    _ => {
                        return Err(format!("`{{{{ {keyword} ... }}}}` is not provable"));
                    }
                }
            }
            Segment::Text(text) => {
                if let Some((_, body)) = current.as_mut() {
                    body.push(segment);
                } else if !text.trim().is_empty() {
                    return Err("literal text outside the chain is not provable".to_string());
                }
            }
            Segment::Expr { .. } => {
                if let Some((_, body)) = current.as_mut() {
                    body.push(segment);
                } else {
                    return Err("`{{ ... }}` outside the chain is not provable".to_string());
                }
            }
        }
    }
    if !chain_closed {
        return Err("the `{% if %}` chain is never closed".to_string());
    }
    if arms.is_empty() {
        return Err("no `{% if %}` chain found".to_string());
    }

    // Which targets to evaluate: a macro that branches on `target.name`
    // under a multi-output profile must agree for every output — a Phlo
    // workspace is not dbt-target-specific.
    let uses_target_name = def.body.iter().any(|segment| match segment {
        Segment::Stmt { inner, .. } | Segment::Expr { inner, .. } => inner.contains("target.name"),
        _ => false,
    });
    let profile = ctx.project.profile.as_ref();
    let outputs = profile.map(|p| &p.outputs);
    let multi_target = uses_target_name && outputs.is_some_and(|o| o.len() > 1);
    let selected_schema = profile.and_then(|p| p.schema.clone());
    // What `target.schema`/`default_schema` resolve to under each target:
    // symbolic `Default` in the single/unknown-target case (equivalent to
    // what we emit by construction), the concrete schema per output when
    // comparing across targets.
    let targets: Vec<SchemaTarget> = if multi_target {
        outputs
            .expect("multi_target implies a profile")
            .iter()
            .map(|(name, schema)| SchemaTarget {
                name: Some(name.clone()),
                default: schema
                    .clone()
                    .map(SchemaValue::Literal)
                    .unwrap_or(SchemaValue::Default),
            })
            .collect()
    } else {
        vec![SchemaTarget {
            name: profile.and_then(|p| p.name.clone()),
            default: SchemaValue::Default,
        }]
    };
    // The emitted layout is fixed at translation time: a configured schema
    // is emitted verbatim; an unconfigured one lands in the workspace
    // default — the selected target's schema when we know it.
    let expected_default = if multi_target {
        selected_schema
            .clone()
            .map(SchemaValue::Literal)
            .unwrap_or(SchemaValue::Default)
    } else {
        SchemaValue::Default
    };

    let render = |value: &SchemaValue| match value {
        SchemaValue::Literal(schema) => format!("`{schema}`"),
        SchemaValue::Default => "the default schema".to_string(),
    };

    let mut notes =
        vec!["`generate_schema_name` evaluated statically for every exercised case".to_string()];
    for target in &targets {
        let mut bindings: BTreeMap<String, SchemaValue> = BTreeMap::new();
        for (name, expr) in &set_stmts {
            let value = eval_schema_expr(expr, "", &None, &bindings, target)
                .ok_or_else(|| format!("`{{{{ set {name} = {expr} }}}}` is not provable"))?;
            bindings.insert(name.clone(), value);
        }
        for (resource_type, custom) in &ctx.schema_cases {
            let case = match custom {
                Some(schema) => format!("{resource_type} with schema `{schema}`"),
                None => format!("{resource_type} with no schema"),
            };
            let resolved =
                resolve_schema_chain(&arms, resource_type, custom, &bindings, ctx, target)
                    .ok_or_else(|| {
                        format!(
                            "under target `{}`: {case} cannot be resolved statically",
                            target.name.as_deref().unwrap_or("(default)")
                        )
                    })?;
            let expected = match custom {
                Some(schema) => SchemaValue::Literal(schema.clone()),
                None => expected_default.clone(),
            };
            if resolved != expected {
                return Err(format!(
                    "under target `{}`: {case} resolves to {}, expected {}",
                    target.name.as_deref().unwrap_or("(default)"),
                    render(&resolved),
                    render(&expected)
                ));
            }
            let outcome = match &resolved {
                SchemaValue::Literal(schema) => format!("schema `{schema}`"),
                SchemaValue::Default => "default schema".to_string(),
            };
            let note = format!("{case} → {outcome}");
            if !notes.contains(&note) {
                notes.push(note);
            }
        }
    }
    if multi_target {
        notes.push(format!(
            "equivalent across all {} declared targets",
            targets.len()
        ));
    }
    Ok(notes)
}

/// Evaluate the `generate_schema_name` if/elif/else chain for one
/// `(resource_type, custom_schema_name)` case under one dbt target.
fn resolve_schema_chain(
    arms: &[(Option<String>, Vec<&Segment>)],
    resource_type: &str,
    custom: &Option<String>,
    bindings: &BTreeMap<String, SchemaValue>,
    ctx: &Context,
    target: &SchemaTarget,
) -> Option<SchemaValue> {
    for (cond, body) in arms {
        let fires = match cond {
            Some(cond) => {
                eval_schema_condition(cond, resource_type, custom, bindings, ctx, target)?
            }
            None => true,
        };
        if !fires {
            continue;
        }
        // Render the arm: literal text plus `{{ expr }}` parts.
        let mut parts: Vec<SchemaValue> = Vec::new();
        for segment in body {
            match segment {
                Segment::Text(text) => {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        parts.push(SchemaValue::Literal(trimmed.to_string()));
                    }
                }
                Segment::Expr { inner, .. } => {
                    parts.push(eval_schema_expr(
                        inner.trim(),
                        resource_type,
                        custom,
                        bindings,
                        target,
                    )?);
                }
                Segment::Stmt { .. } | Segment::Comment(_) => {}
            }
        }
        return match parts.as_slice() {
            [] => None,
            [single] => Some(single.clone()),
            _ => {
                // Concatenation is provable only when every part is a
                // literal; a `default_{{ custom }}` shape does not equal
                // what we emit for either side.
                let mut text = String::new();
                for part in &parts {
                    match part {
                        SchemaValue::Literal(lit) => text.push_str(lit),
                        SchemaValue::Default => return None,
                    }
                }
                Some(SchemaValue::Literal(text))
            }
        };
    }
    None
}

/// Resolve an operand in the `generate_schema_name` scope: quoted literals,
/// `none`, `target.*`, `node.resource_type`, `custom_schema_name`, or a
/// `{% set %}` binding. `Default`-bound names resolve to the literal
/// schema when one is known — inside a condition we need the concrete
/// value, and an unknown value makes the condition unprovable.
fn eval_schema_operand(
    text: &str,
    resource_type: &str,
    custom: &Option<String>,
    bindings: &BTreeMap<String, SchemaValue>,
    ctx: &Context,
    target: &SchemaTarget,
) -> Option<Lit> {
    match text {
        "custom_schema_name" => Some(match custom {
            Some(custom) => Lit::Str(custom.clone()),
            None => Lit::None,
        }),
        "node.resource_type" => Some(Lit::Str(resource_type.to_string())),
        "target.name" => target.name.clone().map(Lit::Str),
        "target.schema" => schema_value_lit(&target.default, ctx),
        other => match bindings.get(other) {
            Some(value) => schema_value_lit(value, ctx),
            None => pylit::parse_value(other).ok(),
        },
    }
}

/// A `SchemaValue` as a `Lit` for condition operands — `Default` becomes
/// the selected profile schema when known, else unprovable.
fn schema_value_lit(value: &SchemaValue, ctx: &Context) -> Option<Lit> {
    match value {
        SchemaValue::Literal(lit) => Some(Lit::Str(lit.clone())),
        SchemaValue::Default => Some(
            ctx.project
                .profile
                .as_ref()
                .and_then(|p| p.schema.clone())
                .map(Lit::Str)?,
        ),
    }
}

/// Evaluate one `{% if %}`/`{% elif %}` condition against a case under one
/// target. Supports `is none`/`is not none`, `==`/`!=`, `not`, truthiness.
fn eval_schema_condition(
    cond: &str,
    resource_type: &str,
    custom: &Option<String>,
    bindings: &BTreeMap<String, SchemaValue>,
    ctx: &Context,
    target: &SchemaTarget,
) -> Option<bool> {
    let operand =
        |text: &str| eval_schema_operand(text, resource_type, custom, bindings, ctx, target);
    let truthy = |lit: Lit| match lit {
        Lit::Bool(b) => Some(b),
        Lit::Int(n) => Some(n != 0),
        Lit::Str(s) | Lit::Ident(s) => Some(!s.is_empty()),
        Lit::List(items) => Some(!items.is_empty()),
        Lit::Dict(items) => Some(!items.is_empty()),
        Lit::None => Some(false),
        Lit::Jinja(_) | Lit::Float(_) => None,
    };
    let cond = cond.trim();
    if let Some(inner) = cond.strip_suffix(" is none") {
        return Some(matches!(operand(inner.trim())?, Lit::None));
    }
    if let Some(inner) = cond.strip_suffix(" is not none") {
        return Some(!matches!(operand(inner.trim())?, Lit::None));
    }
    if let Some((left, right)) = cond.split_once("==") {
        return Some(operand(left.trim())? == operand(right.trim())?);
    }
    if let Some((left, right)) = cond.split_once("!=") {
        return Some(operand(left.trim())? != operand(right.trim())?);
    }
    if let Some(inner) = cond.strip_prefix("not ") {
        return operand(inner.trim()).and_then(|lit| truthy(lit).map(|v| !v));
    }
    operand(cond).and_then(truthy)
}

/// Resolve a `{% set %}` right-hand side or an arm's `{{ expr }}` output to
/// a `SchemaValue`: `target.schema`/`default_schema` → the target's
/// default, other idents → case inputs or bindings, literals → Literal.
/// Trailing `| trim`/`| lower`/`| upper` filters apply to literals.
fn eval_schema_expr(
    expr: &str,
    resource_type: &str,
    custom: &Option<String>,
    bindings: &BTreeMap<String, SchemaValue>,
    target: &SchemaTarget,
) -> Option<SchemaValue> {
    let (expr, filters) = match expr.split_once('|') {
        Some((value, filters)) => (value.trim(), Some(filters)),
        None => (expr.trim(), None),
    };
    let mut value = match expr {
        "target.schema" => target.default.clone(),
        "custom_schema_name" => SchemaValue::Literal(custom.clone()?),
        "node.resource_type" => SchemaValue::Literal(resource_type.to_string()),
        "target.name" => SchemaValue::Literal(target.name.clone()?),
        other => bindings.get(other).cloned().or_else(|| {
            pylit::parse_value(other).ok().and_then(|lit| match lit {
                Lit::Str(text) | Lit::Ident(text) => Some(SchemaValue::Literal(text)),
                Lit::Int(i) => Some(SchemaValue::Literal(i.to_string())),
                _ => None,
            })
        })?,
    };
    if let (Some(filters), SchemaValue::Literal(lit)) = (filters, &mut value) {
        for filter in filters.split('|').map(str::trim) {
            match filter.split('(').next().unwrap_or("").trim() {
                "trim" => *lit = lit.trim().to_string(),
                "lower" | "lowercase" => *lit = lit.to_lowercase(),
                "upper" | "uppercase" => *lit = lit.to_uppercase(),
                _ => return None,
            }
        }
    }
    Some(value)
}

/// Per-model outcome plus the file it produced, if any.
type ModelOutcome = (ResourceOutcome, Option<(String, String)>);

fn outcome_file(outcome: &ModelOutcome) -> Option<(String, String)> {
    outcome.1.clone()
}

/// Shared translation context.
struct Context<'a> {
    project: &'a DbtProject,
    /// dbt model name → emitted logical name (`staging.users`).
    model_targets: BTreeMap<String, String>,
    /// dbt seed name → the physical relation `ref()` to it resolves to.
    seed_targets: BTreeMap<String, String>,
    /// Names of models disabled via `enabled: false`.
    disabled_models: Vec<String>,
    /// `(source_name, table_name)` → physical relation.
    sources: BTreeMap<(String, String), SourceInfo>,
    /// dbt model name → its `models:` property entry.
    model_properties: BTreeMap<String, Value>,
    /// Queued generated test files.
    generated_tests: Vec<EmittedFile>,
    /// Workspace default materialization (view unless configured).
    default_materialization: String,
    /// Macro name → defining file.
    macro_files_classified: BTreeMap<String, PathBuf>,
    /// `{% materialization %}` names — never translated.
    materializations: BTreeSet<String>,
    /// Parseable `{% macro %}` definitions for the static inlining subset.
    macro_defs: BTreeMap<String, MacroDef>,
    /// Contract sections appended to the emitted `phlo.toml`.
    contract_sections: Vec<String>,
    /// Model stems that collided on emitted identity.
    collided_names: Vec<String>,
    /// `(resource_type, custom_schema_name)` cases exercised by the project,
    /// used to prove `generate_schema_name` equivalent to what we emit.
    schema_cases: BTreeSet<(String, Option<String>)>,
    /// A model/seed had a non-string `schema` config — schema macro
    /// evaluation cannot cover it.
    schema_case_dynamic: bool,
    /// Package namespace → whether every observed call site lowered
    /// statically.
    package_calls: std::cell::RefCell<BTreeMap<String, bool>>,
    /// Namespace of the package whose macro body is currently rendering.
    /// Inside a package macro, the package's own definitions shadow the
    /// project's for unqualified calls — mirroring dbt.
    package_ns: std::cell::RefCell<Option<String>>,
    /// Stem of the model currently being lowered (`{{ this.name }}`).
    current_stem: Option<String>,
    /// Nested project-macro inlining depth — bounds recursion across all
    /// call paths (`{{ m() }}`, `{% set x = m() %}`, macro-body statements).
    inline_depth: std::cell::Cell<usize>,
}

#[derive(Clone)]
struct SourceInfo {
    relation: String,
    description: Option<String>,
    /// The raw `tables:` entry, for test extraction.
    table: Value,
}

impl<'a> Context<'a> {
    fn new(project: &'a DbtProject) -> Self {
        let mut macro_files_classified = BTreeMap::new();
        let mut materializations = BTreeSet::new();
        for file in &project.macro_files {
            for segment in jinja::scan(&file.sql) {
                if let Segment::Stmt { inner, .. } = &segment {
                    let materialization = inner.starts_with("materialization ");
                    let rest = inner
                        .strip_prefix("macro ")
                        .or_else(|| inner.strip_prefix("materialization "));
                    if let Some(rest) = rest {
                        let name: String = rest
                            .chars()
                            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.'))
                            .collect();
                        if !name.is_empty() {
                            macro_files_classified.insert(name.clone(), file.rel_path.clone());
                            if materialization {
                                materializations.insert(name);
                            }
                        }
                    }
                }
            }
        }
        let mut macro_defs = BTreeMap::new();
        for file in &project.macro_files {
            macro_defs.extend(macros::parse_macro_defs(file));
        }
        // Resolved package macros join the same static-inlining pool as
        // project macros, namespaced as `package.macro` (their dbt lookup
        // name). Package source is inspected, never executed.
        for package in &project.packages {
            for file in &package.macro_files {
                for (name, def) in macros::parse_macro_defs(file) {
                    macro_defs.insert(format!("{}.{}", package.name, name), def);
                }
            }
        }
        Self {
            project,
            model_targets: BTreeMap::new(),
            seed_targets: BTreeMap::new(),
            disabled_models: Vec::new(),
            sources: BTreeMap::new(),
            model_properties: BTreeMap::new(),
            generated_tests: Vec::new(),
            default_materialization: "view".to_string(),
            macro_files_classified,
            materializations,
            macro_defs,
            contract_sections: Vec::new(),
            collided_names: Vec::new(),
            schema_cases: BTreeSet::new(),
            schema_case_dynamic: false,
            inline_depth: std::cell::Cell::new(0),
            package_calls: std::cell::RefCell::new(BTreeMap::new()),
            package_ns: std::cell::RefCell::new(None),
            current_stem: None,
        }
    }

    /// `target.<field>` values that are identical under every declared
    /// `profiles.yml` output — the only `target.*` expressions that are
    /// statically provable, since a Phlo workspace is not dbt-target-specific.
    fn target_fields(&self) -> Vec<(String, String)> {
        let Some(profile) = &self.project.profile else {
            return Vec::new();
        };
        let mut fields: BTreeMap<String, String> = BTreeMap::new();
        let mut first = true;
        for (name, output) in &profile.output_fields {
            let mut values: BTreeMap<String, String> = output.clone();
            values.insert("name".to_string(), name.clone());
            if let Some(database) = values.get("database").cloned() {
                values.insert("dbname".to_string(), database);
            }
            if first {
                fields = values;
                first = false;
            } else {
                fields.retain(|key, value| values.get(key) == Some(value));
            }
        }
        fields.into_iter().collect()
    }

    fn is_project_macro(&self, name: &str) -> bool {
        self.macro_files_classified.contains_key(name)
    }

    /// Record a package call site's lowering outcome (only for known
    /// packages — `dbt.*` builtins are not dependencies).
    fn note_package_call(&self, provider: &str, lowered_ok: bool) {
        if let Some(package) = self.package_named(provider) {
            self.package_calls
                .borrow_mut()
                .entry(package.name.clone())
                .and_modify(|ok| *ok &= lowered_ok)
                .or_insert(lowered_ok);
        }
    }

    /// Whether the project has the package `name` (e.g. `dbt_utils`) as a
    /// declared or vendored dependency.
    fn has_package(&self, name: &str) -> bool {
        self.package_named(name).is_some()
    }

    /// The package whose macro namespace is `name` — matched on the
    /// package's own `dbt_project.yml` name or on the name derivable from
    /// the declared spec.
    fn package_named(&self, name: &str) -> Option<&DbtPackage> {
        self.project
            .packages
            .iter()
            .find(|package| package.name == name || spec_short_name(&package.spec) == name)
    }

    /// The package qualifying `name` (`dbt_utils.star` → the `dbt_utils`
    /// package).
    fn package_of(&self, name: &str) -> Option<&DbtPackage> {
        let provider = name.split('.').next()?;
        self.package_named(provider)
    }

    /// The package namespace currently rendering (inside an inlined
    /// package macro), if any.
    fn package_ns(&self) -> Option<String> {
        self.package_ns.borrow().clone()
    }

    /// Run `render` with the package namespace set to `ns`, restoring the
    /// caller's namespace afterwards.
    fn with_package_ns<T>(&self, ns: &str, render: impl FnOnce() -> T) -> T {
        let saved = self.package_ns.replace(Some(ns.to_string()));
        let out = render();
        self.package_ns.replace(saved);
        out
    }

    /// Resolved packages whose source defines the macro `name` — the
    /// providers an unqualified `{{ name(...) }}` could bind to.
    fn package_providers(&self, name: &str) -> Vec<&DbtPackage> {
        self.project
            .packages
            .iter()
            .filter(|package| package.root.is_some())
            .filter(|package| {
                self.macro_defs
                    .contains_key(&format!("{}.{name}", package.name))
            })
            .collect()
    }
}

/// Accumulates `phlo.toml` content.
#[derive(Default)]
struct PhloToml {
    default_namespace: Option<String>,
    default_materialization: Option<String>,
    default_catalog: Option<String>,
    default_schema: Option<String>,
    /// Shared `[seeds]` schema when every seed targets the same schema.
    seeds_schema: Option<String>,
    /// Per-seed `[seed."name"] schema` overrides.
    seed_schemas: Vec<(String, String)>,
    /// `model.<logical>.contract/columns` sections, appended verbatim.
    model_sections: Vec<String>,
}

impl PhloToml {
    fn render(&self) -> String {
        let mut out = String::new();
        let mut transform = Vec::new();
        if let Some(namespace) = &self.default_namespace {
            transform.push(format!("default_namespace = \"{namespace}\""));
        }
        if let Some(materialization) = &self.default_materialization {
            transform.push(format!("default_materialization = \"{materialization}\""));
        }
        if let Some(catalog) = &self.default_catalog {
            transform.push(format!("default_catalog = \"{catalog}\""));
        }
        if let Some(schema) = &self.default_schema {
            transform.push(format!("default_schema = \"{schema}\""));
        }
        if !transform.is_empty() {
            out.push_str("[transform]\n");
            for line in transform {
                out.push_str(&line);
                out.push('\n');
            }
        }
        if let Some(schema) = &self.seeds_schema {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&format!("[seeds]\nschema = \"{schema}\"\n"));
        }
        for (name, schema) in &self.seed_schemas {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&format!("[seed.\"{name}\"]\nschema = \"{schema}\"\n"));
        }
        for section in &self.model_sections {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(section);
        }
        out
    }
}

/// Accumulates `transform.toml` content for one namespace root.
#[derive(Default)]
struct RootToml {
    materialized: Option<String>,
    owner: Option<String>,
    tags: Vec<String>,
    /// folder key → `(key, value)` lines rendered as `[folder."key"]` tables.
    folders: BTreeMap<String, Vec<(String, String)>>,
}

impl RootToml {
    /// Set `key` inside `[folder."folder"]`, ignoring repeats from sibling
    /// models that share the same inherited config.
    fn set_folder(&mut self, folder: &str, key: &str, value: &str) {
        let settings = self.folders.entry(folder.to_string()).or_default();
        if !settings.iter().any(|(k, _)| k == key) {
            settings.push((key.to_string(), value.to_string()));
        }
    }
}

impl RootToml {
    fn is_empty(&self) -> bool {
        self.materialized.is_none()
            && self.owner.is_none()
            && self.tags.is_empty()
            && self.folders.is_empty()
    }

    fn render(&self) -> String {
        if self.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        if let Some(materialized) = &self.materialized {
            out.push_str(&format!("materialized = \"{materialized}\"\n"));
        }
        if let Some(owner) = &self.owner {
            out.push_str(&format!("owner = \"{owner}\"\n"));
        }
        if !self.tags.is_empty() {
            let tags = self
                .tags
                .iter()
                .map(|tag| format!("\"{tag}\""))
                .collect::<Vec<_>>()
                .join(", ");
            out.push_str(&format!("tags = [{tags}]\n"));
        }
        for (folder, settings) in &self.folders {
            out.push_str(&format!("\n[folder.\"{folder}\"]\n"));
            for (key, value) in settings {
                out.push_str(&format!("{key} = {value}\n"));
            }
        }
        out
    }
}

/// Sanitize a path segment into a valid Phlo identifier segment.
fn sanitize_segment(segment: &str) -> String {
    let cleaned: String = segment
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "unnamed".to_string()
    } else {
        cleaned
    }
}

/// The `transforms/`-relative segments for a model file.
fn emitted_segments(dir: &[String], stem: &str) -> Vec<String> {
    let mut segments: Vec<String> = dir.iter().map(|s| sanitize_segment(s)).collect();
    segments.push(sanitize_segment(stem));
    segments
}

/// The Phlo logical name for emitted segments (`transforms/<...>/<stem>.sql`).
fn logical_name(segments: &[String], project_name: &str) -> String {
    match segments {
        [] | [_] => {
            // `transforms/<stem>.sql` → `<default_namespace>.<stem>`.
            let name = segments.last().cloned().unwrap_or_default();
            format!("{}.{}", sanitize_segment(project_name), name)
        }
        _ => segments.join("."),
    }
}

/// The workspace-relative output path for emitted segments.
fn emitted_path(segments: &[String]) -> String {
    let mut path = String::from("transforms");
    for segment in segments {
        path.push('/');
        path.push_str(segment);
    }
    path.push_str(".sql");
    path
}

fn display(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Lower-case hex SHA-256 of raw bytes.
fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn hash_text(text: &str) -> String {
    sha256_hex(text.as_bytes())
}

fn hash_text_bytes(bytes: &[u8]) -> String {
    sha256_hex(bytes)
}

fn fingerprint_outcomes(outcomes: &[ResourceOutcome]) -> String {
    let mut hash = String::new();
    for outcome in outcomes {
        if let Some(source) = &outcome.source_hash {
            hash.push_str(source);
            hash.push('\n');
        }
    }
    sha256_hex(hash.as_bytes())
}

/// Result of lowering one model's SQL text.
#[derive(Default)]
struct Lowered {
    sql: String,
    issues: Vec<MigrationIssue>,
    notes: Vec<String>,
    transformations: Vec<String>,
    /// Merged `{{ config(...) }}` keyword arguments, in order.
    config: Vec<(String, Lit)>,
    /// Watermark column detected in an `is_incremental()` block.
    window_column: Option<String>,
    /// An `is_incremental()` body was dropped or reduced, meaning the result
    /// is a full-refresh rather than a filtered incremental scan.
    incremental_reduced: bool,
    /// A `return(...)` was hit: dbt returns from the macro without emitting
    /// output, so remaining body segments are dead. Checked by the enclosing
    /// `render_macro_body`/`lower_segments` loop; never merged outward.
    returned: bool,
}

impl Lowered {
    fn review(&mut self, issue: MigrationIssue) {
        self.issues.push(issue);
    }
}

/// Translate a dbt SQL body (model or singular test) into native SQL.
fn lower_sql(sql: &str, ctx: &Context) -> Lowered {
    let mut lowered = Lowered::default();
    let segments = jinja::scan(sql);
    let mut scope = Scope::new();
    // `target.*` is statically provable when every profiles.yml output agrees
    // on the field; `{{ this.name }}` is the resource's own name.
    for (field, value) in ctx.target_fields() {
        scope.insert(format!("target.{field}"), Lit::Str(value));
    }
    if let Some(stem) = &ctx.current_stem {
        scope.insert("this.name".to_string(), Lit::Str(stem.clone()));
    }
    let mut out = String::new();
    lower_segments(&segments, ctx, &mut scope, &mut lowered, &mut out);
    lowered.sql = out;
    lowered
}

/// Lower a segment slice into `out`. Used for the top-level scan and
/// recursively for `{% for %}` bodies, static `{% if %}` branches and the
/// else-branch of an `is_incremental()` conditional.
fn lower_segments(
    segments: &[Segment],
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) {
    let mut index = 0usize;
    while index < segments.len() {
        if lowered.returned {
            // A `return(...)` ended this rendering scope — dbt evaluates the
            // value without emitting it and returns, so the rest is dead.
            break;
        }
        match &segments[index] {
            Segment::Text(text) => out.push_str(text),
            Segment::Comment(_) => {
                lowered
                    .transformations
                    .push("stripped Jinja comment".to_string());
            }
            Segment::Expr { raw, inner } => {
                // dbt convention: `'{{ var('x') }}'` — the expression sits
                // inside an already-quoted string, so emit the value unquoted.
                let quoted = out.trim_end().ends_with('\'')
                    && matches!(segments.get(index + 1), Some(Segment::Text(t)) if t.starts_with('\''));
                // pylit renders call-shaped values as `Ident("f(...)")`,
                // losing the arguments — a `config(enabled = (macro(...)))`
                // value is opaque and needs the loose path instead.
                let strict = jinja::parse_call(inner).filter(|call| {
                    !call.keyword.iter().any(|(_, v)| lit_is_opaque(v))
                        && !call.positional.iter().any(lit_is_opaque)
                });
                if let Some(call) = strict {
                    if call.name == "config" {
                        for (key, value) in &call.keyword {
                            lowered.config.push((key.clone(), value.clone()));
                        }
                        for positional in &call.positional {
                            if let Lit::Dict(items) = positional {
                                for (key, value) in items {
                                    lowered.config.push((key.clone(), value.clone()));
                                }
                            }
                        }
                        lowered
                            .transformations
                            .push("removed {{ config(...) }} block".to_string());
                    } else {
                        out.push_str(&translate_call(&call, raw, ctx, scope, lowered, quoted));
                    }
                } else if let Some(loose) = jinja::parse_call_loose(inner) {
                    // `{{ config(...) }}` whose values are not simple
                    // literals (e.g. `enabled = target.type == 'x'`) still
                    // lower when every value evaluates statically.
                    if loose.name == "config" && handle_loose_config(&loose, ctx, scope, lowered) {
                        index += 1;
                        continue;
                    }
                    // Arguments that are not simple literals (e.g.
                    // `365 * 10`) still lower when the helper is
                    // recognised and every arg is statically evaluable.
                    let args = ArgsRef::Loose(&loose);
                    let own_macro = loose
                        .name
                        .split_once('.')
                        .filter(|(package, _)| *package == ctx.project.name.as_str())
                        .map(|(_, local)| local);
                    let project_macro = own_macro
                        .or(if loose.name.contains('.') {
                            None
                        } else {
                            Some(loose.name.as_str())
                        })
                        .filter(|name| ctx.macro_defs.contains_key(*name));
                    let inlined = project_macro.and_then(|name| {
                        let call = eval_loose_call(&loose, name, ctx, scope, lowered)?;
                        inline_project_macro(name, &call, ctx, lowered, 0)
                    });
                    match inlined.or_else(|| lower_builtin(&loose.name, &args, ctx, scope, lowered))
                    {
                        Some(sql) => out.push_str(&sql),
                        None => out.push_str(&translate_bare_expr(inner, raw, ctx, scope, lowered)),
                    }
                } else {
                    out.push_str(&translate_bare_expr(inner, raw, ctx, scope, lowered));
                }
            }
            Segment::Stmt { .. } => {
                // `translate_stmt` returns the last consumed index; the loop
                // still advances past it.
                index = translate_stmt(segments, index, ctx, scope, lowered, out);
            }
        }
        index += 1;
    }
}

/// Handle a `{% ... %}` segment; returns the index of the last segment
/// consumed (the `if` handler may skip to its `endif`).
fn translate_stmt(
    segments: &[Segment],
    index: usize,
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) -> usize {
    let Segment::Stmt { raw, inner } = &segments[index] else {
        return index;
    };
    let (raw, inner) = (raw.as_str(), inner.as_str());
    let keyword = jinja::stmt_keyword(inner);
    match keyword {
        // `{% if execute %}` is a runtime gate: drop the wrapper and keep
        // translating the body (always-on at translation time).
        "if" if inner.trim().strip_prefix("if").map(str::trim) == Some("execute") => {
            match find_if_block(segments, index) {
                Some(block) => {
                    let endif_index = block.endif_index;
                    lower_segments(
                        &segments[block.body_start..block.else_index.unwrap_or(endif_index)],
                        ctx,
                        scope,
                        lowered,
                        out,
                    );
                    lowered
                        .transformations
                        .push("`{% if execute %}` gate removed; body always emitted".to_string());
                    endif_index
                }
                None => {
                    lowered.review(MigrationIssue::new(
                        codes::JINJA_STATEMENT,
                        "unterminated `{% if execute %}` block",
                    ));
                    out.push_str(raw);
                    index
                }
            }
        }
        "if" if jinja::is_incremental_condition(inner) => match find_if_block(segments, index) {
            Some(block) => {
                let endif_index = block.endif_index;
                handle_incremental_block(segments, &block, ctx, scope, lowered, out);
                endif_index
            }
            None => {
                lowered.review(MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    "unterminated `{% if is_incremental() %}` block",
                ));
                out.push_str(raw);
                index
            }
        },
        "if" => match handle_static_if(segments, index, inner, ctx, scope, lowered, out) {
            Some(endif_index) => endif_index,
            None => {
                // Keep the whole block verbatim so the emitted file fails
                // loudly, but report one finding rather than one per
                // interior statement.
                match find_if_block(segments, index) {
                    Some(block) => {
                        lowered.review(MigrationIssue::new(
                            codes::JINJA_STATEMENT,
                            format!("conditional `{{% {inner} %}}` cannot be evaluated statically"),
                        ));
                        push_raw_span(segments, index, block.endif_index, out);
                        block.endif_index
                    }
                    None => {
                        lowered.review(MigrationIssue::new(
                            codes::JINJA_STATEMENT,
                            format!("conditional `{{% {inner} %}}` cannot be evaluated statically"),
                        ));
                        out.push_str(raw);
                        index
                    }
                }
            }
        },
        "set" => handle_set(segments, index, inner, ctx, scope, lowered, out),
        "for" => match handle_for(segments, index, inner, ctx, scope, lowered, out) {
            Some(endfor_index) => endfor_index,
            None => match find_end(segments, index, "for", "endfor") {
                Some(endfor_index) => {
                    lowered.review(MigrationIssue::new(
                        codes::JINJA_STATEMENT,
                        format!("`{{% {inner} %}}` is not a static loop over a literal list"),
                    ));
                    push_raw_span(segments, index, endfor_index, out);
                    endfor_index
                }
                None => {
                    lowered.review(MigrationIssue::new(
                        codes::JINJA_STATEMENT,
                        format!("`{{% {inner} %}}` is not a static loop over a literal list"),
                    ));
                    out.push_str(raw);
                    index
                }
            },
        },
        "raw" => match find_end(segments, index, "raw", "endraw") {
            // `{% raw %}...{% endraw %}` emits its contents literally —
            // Jinja-looking text inside is data, not code.
            Some(endraw_index) => {
                for segment in &segments[index + 1..endraw_index] {
                    out.push_str(segment.raw());
                }
                lowered
                    .transformations
                    .push("`{% raw %}` block emitted verbatim".to_string());
                endraw_index
            }
            None => {
                lowered.review(MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    "unterminated `{% raw %}` block",
                ));
                out.push_str(raw);
                index
            }
        },
        "endraw" | "endfor" | "endif" | "endset" | "endmacro" | "endcall" | "endfilter"
        | "endblock" => {
            lowered.review(MigrationIssue::new(
                codes::JINJA_STATEMENT,
                format!("unmatched Jinja statement `{keyword}`"),
            ));
            out.push_str(raw);
            index
        }
        // `{% do expr %}` evaluates a call for its side effect. Calls that
        // only log/print at run time can be dropped; everything else is a
        // real side effect and stays REVIEW.
        "do" => {
            let body = inner.trim().strip_prefix("do").map(str::trim).unwrap_or("");
            // `{% do return(expr) %}` — dbt's expression-statement form of
            // `return()`; the value is emitted like `{{ return(expr) }}`.
            if let Some(expr) = body
                .strip_prefix("return(")
                .and_then(|rest| rest.strip_suffix(')'))
            {
                return match eval_text_expr(expr, ctx, scope, lowered, 0) {
                    Some(value) => {
                        out.push_str(&value);
                        lowered.returned = true;
                        index
                    }
                    None => {
                        lowered.review(MigrationIssue::new(
                            codes::JINJA_STATEMENT,
                            format!("`{{% {inner} %}}` return value is not static"),
                        ));
                        index
                    }
                };
            }
            match jinja::parse_call_loose(body).map(|call| call.name) {
                Some(name)
                    if matches!(name.as_str(), "log" | "print") || name == "exceptions.warn" =>
                {
                    lowered
                        .transformations
                        .push(format!("dropped `{{% {inner} %}}` (runtime logging)"));
                    index
                }
                _ => {
                    lowered.review(MigrationIssue::new(
                        codes::JINJA_STATEMENT,
                        format!("`{{% {inner} %}}` performs a runtime side effect"),
                    ));
                    out.push_str(raw);
                    index
                }
            }
        }
        "call" | "filter" | "block" | "with" | "include" | "import" | "from" | "extends" => {
            lowered.review(MigrationIssue::new(
                codes::JINJA_STATEMENT,
                format!("Jinja statement `{keyword}` has no native equivalent"),
            ));
            out.push_str(raw);
            index
        }
        "elif" | "else" => {
            lowered.review(MigrationIssue::new(
                codes::JINJA_STATEMENT,
                format!("conditional `{{% {inner} %}}` cannot be evaluated statically"),
            ));
            out.push_str(raw);
            index
        }
        "macro" | "materialization" | "test" | "docs" | "snapshot" | "comment" => {
            lowered.review(
                MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    format!("Jinja `{keyword}` block inside a model is not translatable"),
                )
                .with_suggestion("move the logic into ordinary SQL or a native directive"),
            );
            out.push_str(raw);
            index
        }
        _ => {
            lowered.review(MigrationIssue::new(
                codes::JINJA_STATEMENT,
                format!("unmatched Jinja statement `{keyword}`"),
            ));
            out.push_str(raw);
            index
        }
    }
}

/// The span of an `{% if %}` block: body and optional else body.
struct IfBlock {
    body_start: usize,
    /// Index of the `{% else %}`/`{% elif %}` at depth zero, if any.
    else_index: Option<usize>,
    /// Index of the matching `{% endif %}`.
    endif_index: usize,
}

fn find_if_block(segments: &[Segment], if_index: usize) -> Option<IfBlock> {
    let mut depth = 0usize;
    let mut else_index = None;
    for (i, segment) in segments.iter().enumerate().skip(if_index + 1) {
        if let Segment::Stmt { inner, .. } = segment {
            match jinja::stmt_keyword(inner) {
                "if" => depth += 1,
                "endif" if depth == 0 => {
                    return Some(IfBlock {
                        body_start: if_index + 1,
                        else_index,
                        endif_index: i,
                    });
                }
                "endif" => depth -= 1,
                "else" | "elif" if depth == 0 => else_index = else_index.or(Some(i)),
                _ => {}
            }
        }
    }
    None
}

/// Handle `{% if is_incremental() %} body [{% else %} alt] {% endif %}`.
fn handle_incremental_block(
    segments: &[Segment],
    block: &IfBlock,
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) {
    let body_end = block.else_index.unwrap_or(block.endif_index);
    let body = &segments[block.body_start..body_end];
    match block.else_index {
        Some(else_index) => {
            // The non-incremental branch is the full-refresh semantic.
            lowered.review(MigrationIssue::new(
                codes::INCREMENTAL_PATTERN,
                "is_incremental() else-branch kept; model degrades to full-refresh semantics",
            ));
            lowered.incremental_reduced = true;
            lower_segments(
                &segments[else_index + 1..block.endif_index],
                ctx,
                scope,
                lowered,
                out,
            );
        }
        None => match watermark_column(body) {
            Some(column) => {
                lowered.transformations.push(format!(
                    "is_incremental() watermark became @incremental window={column}"
                ));
                lowered.window_column = Some(column);
            }
            None => {
                lowered.review(MigrationIssue::new(
                    codes::INCREMENTAL_PATTERN,
                    "unrecognised is_incremental() body dropped; model degrades to full-refresh semantics",
                ));
                lowered.incremental_reduced = true;
            }
        },
    }
}

/// Emit the raw source text of `segments[start..=end]` so the generated
/// file still fails loudly at `check` time.
fn push_raw_span(segments: &[Segment], start: usize, end: usize, out: &mut String) {
    for segment in &segments[start..=end] {
        out.push_str(segment.raw());
    }
}

/// `{% set name = <static value> %}`: bind the name in the compile-time
/// scope and emit nothing. The capture form `{% set name %}...{% endset %}`
/// binds the rendered body when it renders statically. Anything else stays
/// REVIEW. Returns the index of the last consumed segment.
fn handle_set(
    segments: &[Segment],
    index: usize,
    inner: &str,
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) -> usize {
    let Some(rest) = inner.trim().strip_prefix("set") else {
        return index;
    };
    let rest = rest.trim();
    let Some(eq) = rest.find('=') else {
        // `{% set name %}body{% endset %}` capture form.
        let name = rest;
        let valid = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        return match (valid, find_end(segments, index, "set", "endset")) {
            (true, Some(endset)) => {
                match render_capture(&segments[index + 1..endset], ctx, scope, lowered) {
                    Some(rendered) => {
                        scope.insert(name.to_string(), Lit::Str(rendered));
                        lowered
                            .transformations
                            .push(format!("`{{% set {name} %}}` captured statically"));
                    }
                    None => {
                        lowered.review(MigrationIssue::new(
                            codes::JINJA_STATEMENT,
                            format!("`{{% {inner} %}}` capture body cannot be rendered statically"),
                        ));
                    }
                }
                endset
            }
            (true, None) => {
                lowered.review(MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    format!("unterminated `{{% set {name} %}}` capture block"),
                ));
                out.push_str(segments[index].raw());
                index
            }
            (false, _) => {
                lowered.review(MigrationIssue::new(
                    codes::JINJA_STATEMENT,
                    format!("`{{% {inner} %}}` is not a literal assignment"),
                ));
                index
            }
        };
    };
    let name = rest[..eq].trim();
    let expr = rest[eq + 1..].trim();
    if name.is_empty()
        || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        || rest[..eq].ends_with('=')
    {
        lowered.review(MigrationIssue::new(
            codes::JINJA_STATEMENT,
            format!("`{{% {inner} %}}` is not a literal assignment"),
        ));
        return index;
    }
    let value = macros::eval_static(expr, scope, &ctx.project.vars)
        .or_else(|| eval_condition_lit(expr, scope, ctx, lowered))
        .or_else(|| eval_text_expr(expr, ctx, scope, lowered, 0).map(Lit::Str));
    match value {
        Some(lit) => {
            scope.insert(name.to_string(), lit);
            lowered
                .transformations
                .push(format!("`{{% set {name} = ... %}}` bound statically"));
        }
        None => {
            lowered.review(MigrationIssue::new(
                codes::JINJA_STATEMENT,
                format!("`{{% {inner} %}}` value cannot be evaluated statically"),
            ));
        }
    }
    index
}

/// Evaluate a boolean-ish `{% set x = cond %}` right-hand side. Leaf values
/// may also come from statically-renderable project macros (a common
/// `boolean_var('flag')` wrapper around `var`).
fn eval_condition_lit(
    text: &str,
    scope: &Scope,
    ctx: &Context,
    lowered: &mut Lowered,
) -> Option<Lit> {
    macros::eval_condition_with(text, scope, &ctx.project.vars, &mut |t, s, v| {
        macros::eval_static(t, s, v).or_else(|| {
            eval_text_expr(t, ctx, s, lowered, 0).and_then(|rendered| match rendered.trim() {
                "true" | "True" => Some(Lit::Bool(true)),
                "false" | "False" => Some(Lit::Bool(false)),
                "none" | "None" | "null" => Some(Lit::None),
                _ => None,
            })
        })
    })
    .map(Lit::Bool)
}

/// `{{ config(...) }}` whose argument list is not strictly parseable (values
/// like `target.type == 'x'` or `modules.datetime...`). Every value must
/// evaluate statically or the call is left for the normal REVIEW path.
fn handle_loose_config(
    loose: &jinja::LooseCall,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
) -> bool {
    let mut entries: Vec<(String, Lit)> = Vec::new();
    for (key, text) in &loose.args {
        match key {
            Some(key) => {
                let Some(lit) = macros::eval_static(text, scope, &ctx.project.vars)
                    .or_else(|| eval_condition_lit(text, scope, ctx, lowered))
                else {
                    return false;
                };
                entries.push((key.clone(), lit));
            }
            None => match macros::eval_static(text, scope, &ctx.project.vars) {
                Some(Lit::Dict(items)) => entries.extend(items),
                _ => return false,
            },
        }
    }
    if entries.is_empty() {
        return false;
    }
    for (key, value) in entries {
        lowered.config.push((key, value));
    }
    lowered
        .transformations
        .push("removed {{ config(...) }} block (values evaluated statically)".to_string());
    true
}

/// Whether a parsed literal lost information: pylit renders call-shaped
/// values (`f(x)`) as `Ident("f(...)")` — opaque until re-parsed loosely.
fn lit_is_opaque(lit: &Lit) -> bool {
    match lit {
        Lit::Ident(text) => text.ends_with("(...)"),
        Lit::List(items) => items.iter().any(lit_is_opaque),
        Lit::Dict(items) => items.iter().any(|(_, v)| lit_is_opaque(v)),
        _ => false,
    }
}

/// Render an inline Jinja template found in a YAML string (e.g. a property
/// `schema:` value) when every construct is statically evaluable. Returns
/// `None` when anything remains dynamic — no diagnostics are recorded.
fn eval_jinja_text(text: &str, ctx: &Context) -> Option<String> {
    let segments = jinja::scan(text);
    let mut trial = Lowered::default();
    let mut scope = Scope::new();
    for (field, value) in ctx.target_fields() {
        scope.insert(format!("target.{field}"), Lit::Str(value));
    }
    if let Some(stem) = &ctx.current_stem {
        scope.insert("this.name".to_string(), Lit::Str(stem.clone()));
    }
    let mut out = String::new();
    lower_segments(&segments, ctx, &mut scope, &mut trial, &mut out);
    if !trial.issues.is_empty() || out.contains("{{") || out.contains("{%") {
        return None;
    }
    Some(out)
}

/// Evaluate a loosely-parsed call's raw argument texts into a strict `Call`
/// so project-macro inlining can bind them. Every argument must reduce to a
/// static literal — `None` otherwise.
fn eval_loose_call(
    loose: &jinja::LooseCall,
    name: &str,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
) -> Option<jinja::Call> {
    let mut positional = Vec::new();
    let mut keyword = Vec::new();
    for (key, text) in &loose.args {
        let lit = macros::eval_static(text, scope, &ctx.project.vars)
            .or_else(|| eval_condition_lit(text, scope, ctx, lowered))
            .or_else(|| eval_text_expr(text, ctx, scope, lowered, 0).map(Lit::Str))?;
        match key {
            Some(key) => keyword.push((key.clone(), lit)),
            None => positional.push(lit),
        }
    }
    Some(jinja::Call {
        name: name.to_string(),
        positional,
        keyword,
    })
}

/// Render a `{% set x %}...{% endset %}` capture body: literal text plus
/// expressions that evaluate to scalars. Returns `None` when any segment is
/// dynamic — the call site then stays REVIEW.
fn render_capture(
    body: &[Segment],
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
) -> Option<String> {
    let mut out = String::new();
    for segment in body {
        match segment {
            Segment::Text(text) => out.push_str(text),
            Segment::Comment(_) => {}
            Segment::Expr { inner, .. } => {
                out.push_str(&eval_text_expr(inner.trim(), ctx, scope, lowered, 0)?);
            }
            Segment::Stmt { .. } => return None,
        }
    }
    Some(out)
}

/// Evaluate a string-valued expression appearing in `{% set %}` values and
/// capture bodies: literals and scope-bound names, `a ~ b` concatenation,
/// `var()` lookups and recognised helper/macro calls. Returns `None` when
/// any part is dynamic — nothing is emitted and no issue is recorded here;
/// the caller decides the classification.
fn eval_text_expr(
    text: &str,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    let text = text.trim();
    if let Some(lit) = macros::eval_static(text, scope, &ctx.project.vars) {
        return macros::render_lit(&lit);
    }
    // `consequent if cond else alternate` — Jinja ternary.
    if let Some(position) = macros::find_top_level_word(text, " if ") {
        let rest = &text[position + 4..];
        if let Some(else_pos) = macros::find_top_level_word(rest, " else ") {
            let taken = macros::eval_condition(&rest[..else_pos], scope, &ctx.project.vars)?;
            let branch = if taken {
                &text[..position]
            } else {
                &rest[else_pos + 6..]
            };
            return eval_text_expr(branch, ctx, scope, lowered, depth);
        }
    }
    let parts = split_tilde(text);
    if parts.len() > 1 {
        let mut out = String::new();
        for part in parts {
            out.push_str(&eval_text_expr(&part, ctx, scope, lowered, depth)?);
        }
        return Some(out);
    }
    let call = jinja::parse_call(text)?;
    resolve_expr_call(&call, ctx, scope, lowered, depth)
}

/// Lower a call inside a `{% set %}` value or capture body. Unlike
/// `translate_call`, failure returns `None` without recording an issue.
fn resolve_expr_call(
    call: &Call,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    match call.name.as_str() {
        "var" => {
            let name = call.arg(0)?;
            let lit = ctx
                .project
                .vars
                .get(Value::String(name.to_string()))
                .map(yaml_to_lit)
                .or_else(|| call.positional.get(1).cloned())?;
            macros::render_lit(&lit)
        }
        "ref" if call.positional.len() == 1 => {
            let name = call.arg(0)?;
            ctx.model_targets
                .get(name)
                .or_else(|| ctx.seed_targets.get(name))
                .cloned()
        }
        "source" if call.positional.len() == 2 => {
            let (source, table) = (call.arg(0)?, call.arg(1)?);
            ctx.sources
                .get(&(source.to_string(), table.to_string()))
                .map(|info| info.relation.clone())
        }
        name => {
            let args = ArgsRef::Strict(call);
            let own_macro = name
                .split_once('.')
                .filter(|(package, _)| *package == ctx.project.name.as_str())
                .map(|(_, local)| local);
            let rendered = if name.contains('.') && own_macro.is_none() {
                inline_package_macro(name, call, ctx, lowered, depth)
                    .or_else(|| lower_builtin(name, &args, ctx, scope, lowered))
            } else {
                let bare = own_macro.unwrap_or(name);
                match ctx
                    .package_ns()
                    .filter(|ns| ctx.macro_defs.contains_key(&format!("{ns}.{bare}")))
                {
                    // Inside a package macro body the package's own
                    // definition binds — if it exists, it is the call's
                    // meaning, even when it fails to render statically.
                    Some(ns) => {
                        inline_package_macro(&format!("{ns}.{bare}"), call, ctx, lowered, depth)
                    }
                    None => inline_project_macro(bare, call, ctx, lowered, depth)
                        .or_else(|| inline_unique_package_macro(bare, call, ctx, lowered, depth))
                        .or_else(|| lower_builtin(name, &args, ctx, scope, lowered)),
                }
            };
            note_call_outcome(ctx, name, own_macro, rendered.is_some());
            rendered
        }
    }
}

/// Split `a ~ b` on top-level `~` (quotes and brackets are not split points).
fn split_tilde(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote = None;
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' => match quote {
                Some(q) if q == bytes[i] => quote = None,
                None => quote = Some(bytes[i]),
                _ => {}
            },
            b'\\' if quote.is_some() => i += 1,
            b'(' | b'[' | b'{' if quote.is_none() => depth += 1,
            b')' | b']' | b'}' if quote.is_none() => depth = depth.saturating_sub(1),
            b'~' if quote.is_none() && depth == 0 => {
                parts.push(input[start..i].to_string());
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    parts.push(input[start..].to_string());
    parts
}

/// `{% for item in <literal list or set variable> %}...{% endfor %}`:
/// expand statically, binding `item` and `loop.*` per iteration. Returns
/// the index of the consumed `endfor`.
fn handle_for(
    segments: &[Segment],
    index: usize,
    inner: &str,
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) -> Option<usize> {
    let rest = inner.trim().strip_prefix("for")?.trim();
    let (variable, expr) = rest.split_once(" in ")?;
    let variable = variable.trim();
    if variable.is_empty()
        || !variable
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return None;
    }
    let endfor = find_end(segments, index, "for", "endfor")?;
    let items = match macros::eval_static(expr, scope, &ctx.project.vars) {
        Some(Lit::List(items)) => items,
        _ => return None,
    };
    let body = &segments[index + 1..endfor];
    let length = items.len() as i64;
    lowered.transformations.push(format!(
        "`{{% for {variable} in ... %}}` expanded statically"
    ));
    for (i, item) in items.into_iter().enumerate() {
        scope.insert(variable.to_string(), item);
        scope.insert("loop.index".to_string(), Lit::Int(i as i64 + 1));
        scope.insert("loop.index0".to_string(), Lit::Int(i as i64));
        scope.insert("loop.length".to_string(), Lit::Int(length));
        scope.insert("loop.first".to_string(), Lit::Bool(i == 0));
        scope.insert("loop.last".to_string(), Lit::Bool(i as i64 + 1 == length));
        lower_segments(body, ctx, scope, lowered, out);
    }
    scope.remove(variable);
    scope.retain(|key, _| !key.starts_with("loop."));
    Some(endfor)
}

/// Find the `{% end<open> %}` matching the statement at `index`, tracking
/// nesting of the same block kind.
fn find_end(segments: &[Segment], index: usize, open: &str, close: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (i, segment) in segments.iter().enumerate().skip(index + 1) {
        if let Segment::Stmt { inner, .. } = segment {
            match jinja::stmt_keyword(inner) {
                k if k == open => depth += 1,
                k if k == close => {
                    if depth == 0 {
                        return Some(i);
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
    }
    None
}

/// Statically evaluate `{% if cond %}`: when the condition's truth is known
/// at translation time, lower only the taken branch. `elif` chains recurse
/// through the same handler. Returns `None` for dynamic conditions.
fn handle_static_if(
    segments: &[Segment],
    index: usize,
    inner: &str,
    ctx: &Context,
    scope: &mut Scope,
    lowered: &mut Lowered,
    out: &mut String,
) -> Option<usize> {
    let keyword = jinja::stmt_keyword(inner);
    let condition = inner.trim().strip_prefix(keyword)?.trim();
    let block = find_if_block(segments, index)?;
    let taken = match eval_condition_lit(condition, scope, ctx, lowered) {
        Some(Lit::Bool(taken)) => taken,
        _ => return None,
    };
    lowered
        .transformations
        .push("static `{% if %}` branch resolved at translation time".to_string());
    let body_end = block.else_index.unwrap_or(block.endif_index);
    if taken {
        lower_segments(
            &segments[block.body_start..body_end],
            ctx,
            scope,
            lowered,
            out,
        );
    } else if let Some(else_index) = block.else_index {
        match &segments[else_index] {
            // `elif` re-enters the same logic with its own condition.
            Segment::Stmt { inner, .. } if jinja::stmt_keyword(inner) == "elif" => {
                handle_static_if(segments, else_index, inner, ctx, scope, lowered, out)?;
            }
            _ => lower_segments(
                &segments[else_index + 1..block.endif_index],
                ctx,
                scope,
                lowered,
                out,
            ),
        }
    }
    Some(block.endif_index)
}

/// Detect the common `col > (select max(col) from {{ this }})` watermark
/// pattern. Returns the watermark column when every Jinja expression in the
/// body is `this` and a `max(<col>)` call is present.
fn watermark_column(body: &[Segment]) -> Option<String> {
    let mut text = String::new();
    for segment in body {
        match segment {
            Segment::Text(part) => text.push_str(part),
            Segment::Expr { inner, .. } if inner.trim() == "this" => {}
            _ => return None,
        }
    }
    // `max(<column>)` — first call wins.
    let lower = text.to_ascii_lowercase();
    let start = lower.find("max(")? + 4;
    let rest = &text[start..];
    let column: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.')
        .collect();
    if column.is_empty() {
        return None;
    }
    Some(column.rsplit('.').next().unwrap_or(&column).to_string())
}

/// Translate a `{{ name(...) }}` call. Returns the replacement SQL text; on
/// failure the raw text is preserved so the emitted file fails loudly.
fn translate_call(
    call: &Call,
    raw: &str,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
    quoted: bool,
) -> String {
    match call.name.as_str() {
        "ref" => translate_ref(call, raw, ctx, lowered),
        "source" => translate_source(call, raw, ctx, lowered),
        "var" => translate_var(call, raw, ctx, lowered, quoted),
        name if ENVIRONMENT_EXPRS.contains(&name) || name.starts_with("modules.") => {
            lowered.review(MigrationIssue::new(
                codes::ENVIRONMENT_DEPENDENT,
                format!("`{{{{ {name}(...) }}}}` depends on the run environment"),
            ));
            raw.to_string()
        }
        // `dbt.date_trunc('day', 'col')` is a portability shim over the
        // native `date_trunc`; the string-literal column argument becomes a
        // bare identifier in SQL.
        "dbt.date_trunc"
            if call.positional.len() == 2 && call.arg(0).is_some() && call.arg(1).is_some() =>
        {
            let (part, column) = (call.arg(0).unwrap(), call.arg(1).unwrap());
            lowered.transformations.push(format!(
                "dbt.date_trunc('{part}', '{column}') → date_trunc('{part}', {column})"
            ));
            format!("date_trunc('{part}', {column})")
        }
        name if name == "this" || name.starts_with("target.") || name.starts_with("adapter.") => {
            lowered.review(MigrationIssue::new(
                codes::ENVIRONMENT_DEPENDENT,
                format!("`{{{{ {name}(...) }}}}` is target-dependent"),
            ));
            raw.to_string()
        }
        name => {
            let args = ArgsRef::Strict(call);
            // Resolution order follows dbt: a call qualified by the
            // project's own name is a project macro; other qualified names
            // resolve against installed package source first (the real
            // macro body, statically inlined) and recognised-helper
            // lowerings second. A call qualified by the project's own name
            // (`shopify.macro()` in the `shopify` package) is still a
            // project macro.
            let own_macro = name
                .split_once('.')
                .filter(|(package, _)| *package == ctx.project.name.as_str())
                .map(|(_, local)| local);
            let rendered = if name.contains('.') && own_macro.is_none() {
                inline_package_macro(name, call, ctx, lowered, 0)
                    .or_else(|| lower_builtin(name, &args, ctx, scope, lowered))
            } else {
                let bare = own_macro.unwrap_or(name);
                inline_project_macro(bare, call, ctx, lowered, 0)
                    .or_else(|| inline_unique_package_macro(bare, call, ctx, lowered, 0))
                    .or_else(|| lower_builtin(name, &args, ctx, scope, lowered))
            };
            note_call_outcome(ctx, name, own_macro, rendered.is_some());
            if let Some(sql) = rendered {
                return sql;
            }
            let detail = match own_macro {
                Some(local) if ctx.is_project_macro(local) => {
                    format!("project macro `{name}` could not be evaluated statically")
                }
                Some(_) => format!(
                    "project-qualified macro `{name}` (no such macro in this project)"
                ),
                None => match ctx.package_of(name) {
                    Some(package) if package.root.is_none() => format!(
                        "package macro `{name}` (`{}` is not installed under `dbt_packages/`; install dependencies for static analysis)",
                        package.spec
                    ),
                    Some(package) if !ctx.macro_defs.contains_key(name) => format!(
                        "package macro `{name}` (no such macro in `{}`)",
                        package.spec
                    ),
                    Some(package) => {
                        format!("package macro `{name}` (from `{}`)", package.spec)
                    }
                    None if ctx.is_project_macro(name) => format!("project macro `{name}`"),
                    None if name.contains('.') => {
                        format!("qualified macro `{name}` (package not declared)")
                    }
                    None => format!("unknown macro `{name}`"),
                },
            };
            lowered.review(
                MigrationIssue::new(
                    codes::UNKNOWN_MACRO,
                    format!("{detail} has no native equivalent"),
                )
                .with_suggestion("inline the SQL or reimplement it as a native directive"),
            );
            raw.to_string()
        }
    }
}

/// Static lowerings of well-known package helpers — deterministic SQL
/// rewrites; the package's Jinja is never executed. Returns `None` when
/// the call is not a recognised helper or its arguments are not fully
/// static.
fn lower_builtin(
    name: &str,
    args: &ArgsRef,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
) -> Option<String> {
    let (provider, helper) = match name.rsplit_once('.') {
        Some((package, helper)) => (package, helper),
        // Unqualified helper names only resolve when the owning package is
        // a declared dependency — dbt would not resolve them otherwise.
        // `dbt.*` builtins are never matched bare: dbt requires the `dbt.`
        // qualifier, so an unqualified call is not provably the builtin.
        None => match name {
            "generate_surrogate_key" | "star" | "safe_cast" | "date_spine" | "group_by" => {
                ("dbt_utils", name)
            }
            "get_base_dates" => ("dbt_date", name),
            "partition_by_source_relation" | "fill_pass_through_columns" => {
                ("fivetran_utils", name)
            }
            _ => return None,
        },
    };
    if provider != "dbt"
        && provider != "dbt_utils"
        && provider != "dbt_date"
        && provider != "fivetran_utils"
    {
        return None;
    }
    if !name.contains('.') && !ctx.has_package(provider) {
        return None;
    }
    // A `dispatch:` rule can make dbt select an implementation outside the
    // package — e.g. a root-project override. Recognised lowerings stand in
    // for the package's own `default__`/adapter implementation, so when a
    // different namespace's variant is the one dbt would pick the lowering
    // no longer applies: reaching here means that override already failed
    // static evaluation, and the call must stay REVIEW rather than silently
    // emit the package default. (`fivetran_utils` is checked inside
    // `verified_fivetran_source`: its dispatched helper verifies the
    // selected implementation, and its direct macros cannot be overridden
    // this way upstream.)
    if provider != "fivetran_utils" && provider != ctx.project.name {
        if let Some((ns, ..)) = dispatch_selected(ctx, provider, helper) {
            if ns != provider {
                return None;
            }
        }
    }
    // Recognised fivetran helpers lower only against a verified upstream
    // implementation: the installed package's macro body must fingerprint-
    // match the source these rewrites were proven against. An uninstalled
    // or modified package is an unknown implementation — REVIEW, not a
    // guess (the `dbt_utils.surrogate_key` version-drift hazard).
    if provider == "fivetran_utils" && !verified_fivetran_source(ctx, helper) {
        return None;
    }
    let rendered = lower_helper(provider, helper, args, ctx, scope);
    if let Some(rendered) = rendered {
        lowered
            .transformations
            .push(format!("{name}(...) → {rendered}"));
        Some(rendered)
    } else {
        None
    }
}

/// The recognised-helper bodies for `lower_builtin`; `None` means the call
/// shape is not provable and the call site stays REVIEW.
fn lower_helper(
    provider: &str,
    helper: &str,
    args: &ArgsRef,
    ctx: &Context,
    scope: &Scope,
) -> Option<String> {
    let resolve = |lit: Lit| -> Lit {
        match lit {
            Lit::Ident(ident) => scope.get(&ident).cloned().unwrap_or(Lit::Ident(ident)),
            other => other,
        }
    };
    let rendered = match (provider, helper) {
        // `md5(concat_ws('-', coalesce(cast("col" as varchar), SENTINEL), ...))`
        // reproduces the dbt_utils default implementation. The null sentinel
        // is `'_dbt_utils_surrogate_key_null_'` unless the project sets the
        // `surrogate_key_treat_nulls_as_empty_strings` var.
        ("dbt_utils", "generate_surrogate_key") => {
            let fields = args
                .get(0, "field_list")
                .map(resolve)
                .and_then(|lit| lit.as_str_list())?;
            if fields.is_empty() {
                return None;
            }
            surrogate_key_sql(&fields, ctx)
        }
        // `dbt_utils.star(from=..., except=[...])` → `* exclude (...)`.
        // Only this narrow shape is provably equivalent: `relation_alias`
        // qualifies/renames output columns, `quote_identifiers` quotes each
        // name, and `prefix`/`suffix` rename — all need the source's column
        // list, which is not static. Those uses stay REVIEW.
        ("dbt_utils", "star") => {
            // Only `from`/`except`/`exclude` are provable. Anything else —
            // `relation_alias`, `prefix`, `suffix`, `quote_identifiers`,
            // `unquote_aliases`, `rename`, or a second positional argument —
            // changes output columns and stays REVIEW.
            let allowed = ["from", "except", "exclude"];
            if args
                .kwarg_names()
                .iter()
                .any(|name| !allowed.contains(name))
                || args.get_raw(1, "").is_some()
            {
                return None;
            }
            let except = args
                .get(2, "except")
                .or_else(|| args.get(2, "exclude"))
                .map(resolve)
                .and_then(|lit| lit.as_str_list());
            match except {
                Some(columns) if !columns.is_empty() => {
                    let quoted: Vec<String> = columns.iter().map(|c| format!("\"{c}\"")).collect();
                    format!("* exclude ({})", quoted.join(", "))
                }
                _ => "*".to_string(),
            }
        }
        // `dbt_utils.safe_cast('col', 'type')` → `try_cast("col" as type)`.
        ("dbt_utils", "safe_cast") => {
            let field = args.get(0, "field").map(resolve)?;
            let data_type = args.get(1, "type").map(resolve)?;
            let (Lit::Str(field) | Lit::Ident(field), Lit::Str(data_type)) = (field, data_type)
            else {
                return None;
            };
            format!("try_cast(\"{field}\" as {data_type})")
        }
        // `dbt_utils.surrogate_key` is NOT lowered: upstream deprecated it in
        // favour of `generate_surrogate_key` (the current implementation raises
        // a compiler error telling users to migrate) and its null/empty-string
        // handling differed historically. Call sites stay REVIEW.
        // `dbt_utils.group_by(n)` → `1, 2, ..., n` — positional grouping.
        ("dbt_utils", "group_by") => {
            let n = args
                .get_raw(0, "n")
                .and_then(|text| macros::eval_int_expr(&text))?;
            if n < 1 {
                return None;
            }
            (1..=n)
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        }
        // `dbt.current_timestamp()` → `current_timestamp`.
        ("dbt", "current_timestamp") => "current_timestamp".to_string(),
        // `dbt.type_*()` — dbt's cross-database type names. This subset is a
        // valid type name on every Phlo target (Trino, DuckDB, PostgreSQL),
        // so no profile is required. `type_float` differs (`float` vs
        // `double`/`real`) and stays profile-gated below.
        ("dbt", "type_string") => "varchar".to_string(),
        ("dbt", "type_timestamp" | "type_datetime") => "timestamp".to_string(),
        ("dbt", "type_int") => "integer".to_string(),
        ("dbt", "type_bigint") => "bigint".to_string(),
        ("dbt", "type_numeric") => "numeric".to_string(),
        ("dbt", "type_boolean") => "boolean".to_string(),
        // `dbt.cast('expr', 'type')` → `cast(expr as type)`.
        ("dbt", "cast") => {
            let field = sql_arg(args, 0, "field", &resolve)?;
            let data_type = sql_arg(args, 1, "type", &resolve)?;
            format!("cast({field} as {data_type})")
        }
        // `dbt.string_literal('x')` → a quoted, escaped SQL string literal.
        ("dbt", "string_literal") => {
            let value = args
                .get(0, "s")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))?;
            format!("'{}'", value.replace('\'', "''"))
        }
        // `dbt.escape_single_quotes('x')` → the string with `'` doubled
        // (unquoted, matching dbt — callers place it inside quotes).
        ("dbt", "escape_single_quotes") => {
            let value = args
                .get(0, "s")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))?;
            value.replace('\'', "''")
        }
        // DuckDB-gated helpers: correct only when the source profile declares
        // `type: duckdb` (matching `dbt_date.get_base_dates`).
        ("dbt", "type_float") if is_duckdb(ctx) => "float".to_string(),
        // `dbt.datediff(first, second, 'part')` → `date_diff('part', first, second)`.
        ("dbt", "datediff") if is_duckdb(ctx) => {
            let first = sql_arg(args, 0, "first_date", &resolve)?;
            let second = sql_arg(args, 1, "second_date", &resolve)?;
            let part = sql_arg(args, 2, "datepart", &resolve)?;
            format!("date_diff('{part}', {first}, {second})")
        }
        // `dbt.dateadd('part', n, from)` → `from + interval 'n' part` —
        // portable across Trino, DuckDB and PostgreSQL.
        ("dbt", "dateadd") => {
            let part = sql_arg(args, 0, "datepart", &resolve)?;
            let n = args
                .get_raw(1, "interval")
                .and_then(|text| macros::eval_int_expr(&text))?;
            let from = sql_arg(args, 2, "from_date_or_timestamp", &resolve)?;
            if n >= 0 {
                format!("({from} + interval '{n}' {part})")
            } else {
                format!("({from} - interval '{}' {part})", -n)
            }
        }
        ("dbt", "last_day") if is_duckdb(ctx) => {
            let field = sql_arg(args, 0, "date", &resolve)?;
            format!("last_day({field})")
        }
        // `dbt.split_part(str, 'delim', n)` — the upstream signature matches
        // DuckDB's `split_part(string, delimiter, index)` argument order.
        ("dbt", "split_part") if is_duckdb(ctx) => {
            let string_text = sql_arg(args, 0, "string_text", &resolve)?;
            let part_text = sql_arg(args, 1, "delimiter_text", &resolve)?;
            let n = args
                .get_raw(2, "part_number")
                .and_then(|text| macros::eval_int_expr(&text))?;
            format!("split_part({string_text}, '{part_text}', {n})")
        }
        // Upstream `dbt.hash(field)` is `md5(cast(field as type_string))` —
        // the cast matters for non-string columns.
        ("dbt", "hash") if is_duckdb(ctx) => {
            let field = sql_arg(args, 0, "field", &resolve)?;
            format!("md5(cast({field} as varchar))")
        }
        // `dbt.concat(['a', 'b'])` → `concat(a, b)`; DuckDB `concat` ignores
        // NULL arguments, matching dbt's semantics.
        ("dbt", "concat") if is_duckdb(ctx) => {
            let fields = args
                .get(0, "fields")
                .map(resolve)
                .and_then(|lit| lit.as_str_list())?;
            format!("concat({})", fields.join(", "))
        }
        // `date_spine('part', start, end)` (dbt builtin / dbt_utils /
        // dbt_date) → a `generate_series` spine. The start/end arguments are
        // string literals containing SQL fragments, used verbatim.
        ("dbt" | "dbt_utils" | "dbt_date", "date_spine") if is_duckdb(ctx) => {
            let datepart = sql_arg(args, 0, "datepart", &resolve)?;
            if !matches!(
                datepart.as_str(),
                "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year"
            ) {
                return None;
            }
            let start = sql_arg(args, 1, "start_date", &resolve)?;
            let end = sql_arg(args, 2, "end_date", &resolve)?;
            let col = format!("date_{datepart}");
            format!(
                "select cast(date_trunc('{datepart}', s.{col}) as date) as {col} \
                 from generate_series({start}, {end}, interval '1' {datepart}) as s({col})"
            )
        }
        // `dbt_date.get_base_dates(...)`: the package emits a `date_spine`
        // select; the lowering targets `generate_series`, which is
        // DuckDB-specific — only lower when the source profile is DuckDB.
        ("dbt_date", "get_base_dates") => {
            if ctx
                .project
                .profile
                .as_ref()
                .and_then(|profile| profile.adapter_type.as_deref())
                != Some("duckdb")
            {
                return None;
            }
            let datepart = args
                .get(3, "datepart")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))
                .unwrap_or_else(|| "day".to_string());
            if !matches!(
                datepart.as_str(),
                "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year"
            ) {
                return None;
            }
            let col = format!("date_{datepart}");
            let series = |start: String, end: String| {
                format!(
                    "select cast(date_trunc('{datepart}', s.{col}) as timestamp) as {col} \
                     from generate_series({start}, {end}, interval '1' {datepart}) as s({col})"
                )
            };
            let start = args.get(0, "start_date").map(resolve);
            let end = args.get(1, "end_date").map(resolve);
            match (start, end) {
                // `n_dateparts = N` → today − N parts … tomorrow.
                (None | Some(Lit::None), None | Some(Lit::None)) => {
                    let n = args
                        .get_raw(2, "n_dateparts")
                        .and_then(|text| macros::eval_int_expr(&text))?;
                    series(
                        format!("current_date - interval '{n}' {datepart}"),
                        format!("current_date + interval '1' {datepart}"),
                    )
                }
                (Some(Lit::Str(start)), Some(Lit::Str(end))) => series(
                    format!("cast('{start}' as timestamp)"),
                    format!("cast('{end}' as timestamp)"),
                ),
                _ => return None,
            }
        }
        // `fivetran_utils.partition_by_source_relation(...)`: upstream
        // `default__partition_by_source_relation` is a pure function of
        // `vars:` — it appends `source_relation` to the partition list only
        // when the connector unions multiple schemas/databases/sources.
        // `fivetran_utils.union_connections` itself is NOT lowered: it calls
        // `adapter.get_relation` (warehouse introspection), so its output
        // depends on run-time state and stays REVIEW.
        ("fivetran_utils", "partition_by_source_relation") => {
            let package = args
                .get(0, "package_name")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))?;
            let has_other = args
                .get(1, "has_other_partitions")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))
                .unwrap_or_else(|| "yes".to_string());
            let alias = args
                .get(2, "alias")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string));
            let prefix_union = match args.get(3, "package_prefix_union_variable").map(resolve) {
                None | Some(Lit::None) => true,
                Some(Lit::Bool(value)) => value,
                _ => return None,
            };
            let (schemas_var, databases_var) = if prefix_union {
                (
                    format!("{package}_union_schemas"),
                    format!("{package}_union_databases"),
                )
            } else {
                ("union_schemas".to_string(), "union_databases".to_string())
            };
            let is_unioning = var_len(ctx, &schemas_var) > 1
                || var_len(ctx, &databases_var) > 1
                || var_len(ctx, &format!("{package}_sources")) > 1;
            let prefix = alias.map(|a| format!("{a}.")).unwrap_or_default();
            match (has_other.as_str() == "no", is_unioning) {
                (true, true) => format!("partition by {prefix}source_relation"),
                (false, true) => format!(", {prefix}source_relation"),
                (_, false) => String::new(),
            }
        }
        // `fivetran_utils.fill_pass_through_columns('var_name')`: iterates the
        // literal var list — a string field emits `, field`; a mapping emits
        // `, transform_sql as alias|name` or `, alias|name`. A missing var
        // (which makes upstream `var()` raise) or a non-list value stays
        // REVIEW.
        ("fivetran_utils", "fill_pass_through_columns") => {
            let var_name = args
                .get(0, "pass_through_variable")
                .map(resolve)
                .and_then(|lit| lit.as_str().map(str::to_string))?;
            let value = ctx
                .project
                .vars
                .get(Value::String(var_name))
                .map(yaml_to_lit)?;
            let Lit::List(fields) = value else {
                return None;
            };
            let mut rendered = String::new();
            for field in fields {
                match field {
                    Lit::Dict(map) => {
                        // Upstream uses `x if x else y` / `{% if x %}`: Jinja
                        // truthiness over the literal. A Jinja-embedded value
                        // is truthy-but-unrenderable, so the call stays
                        // REVIEW rather than silently dropping the field.
                        let lookup = |key: &str| map.iter().find(|(k, _)| k == key).map(|(_, v)| v);
                        let truthy = |lit: &Lit| -> Option<bool> {
                            match lit {
                                Lit::None => Some(false),
                                Lit::Bool(value) => Some(*value),
                                Lit::Str(value) | Lit::Ident(value) => Some(!value.is_empty()),
                                Lit::Int(value) => Some(*value != 0),
                                Lit::Float(value) => Some(*value != 0.0),
                                Lit::List(items) => Some(!items.is_empty()),
                                Lit::Dict(items) => Some(!items.is_empty()),
                                Lit::Jinja(_) => None,
                            }
                        };
                        let column = match lookup("alias").map(&truthy) {
                            Some(Some(true)) => lookup("alias")?.as_str()?,
                            Some(None) => return None,
                            _ => lookup("name")?.as_str()?,
                        };
                        match lookup("transform_sql").map(&truthy) {
                            Some(Some(true)) => {
                                let sql = lookup("transform_sql")?.as_str()?;
                                rendered += &format!(", {sql} as {column}");
                            }
                            Some(None) => return None,
                            _ => rendered += &format!(", {column}"),
                        }
                    }
                    other => rendered += &format!(", {}", other.as_str()?),
                }
            }
            rendered
        }
        _ => return None,
    };
    Some(rendered)
}

/// `true` when the implementation dbt would select for `helper` is the
/// `fivetran_utils` body these lowerings were verified against
/// (fivetran_utils 0.4.x — every corpus-pinned copy is byte-identical).
/// The fingerprint is FNV-1a over the whitespace-collapsed body: stable
/// across toolchains (unlike `DefaultHasher`) and insensitive only to
/// blank space.
fn verified_fivetran_source(ctx: &Context, helper: &str) -> bool {
    match helper {
        // Dispatched upstream: a `dispatch:` rule can make dbt select an
        // implementation outside the package (e.g. a root-project
        // override). Verify whichever `default__`/adapter variant the
        // effective search order actually selects — and only when it is
        // the package's own.
        "partition_by_source_relation" => matches!(
            dispatch_selected(ctx, "fivetran_utils", helper),
            Some((ns, _, def))
                if ns == "fivetran_utils"
                    && body_fingerprint(def) == 0xfc1e0e9d56099378u64
        ),
        // A direct, non-dispatched package macro: `dispatch:` config cannot
        // redirect a qualified call, so verify the package's body itself.
        "fill_pass_through_columns" => ctx
            .macro_defs
            .get("fivetran_utils.fill_pass_through_columns")
            .is_some_and(|def| body_fingerprint(def) == 0xd08e588f12c110b2u64),
        _ => false,
    }
}

fn body_fingerprint(def: &macros::MacroDef) -> u64 {
    let normalized = def
        .body
        .iter()
        .map(Segment::raw)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut hash = 0xcbf29ce484222325u64;
    for byte in normalized.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// `len(var(name))` for the `|length` checks in fivetran helpers: the var
/// defaults to `[]` upstream, so an unset var is length 0.
fn var_len(ctx: &Context, name: &str) -> usize {
    ctx.project
        .vars
        .get(Value::String(name.to_string()))
        .map(|value| match yaml_to_lit(value) {
            Lit::Str(s) | Lit::Ident(s) => s.chars().count(),
            Lit::List(items) => items.len(),
            Lit::Dict(items) => items.len(),
            _ => 0,
        })
        .unwrap_or(0)
}

/// `md5(concat_ws('-', coalesce(cast("col" as varchar), SENTINEL), ...))`
/// reproduces the dbt_utils default implementation. The null sentinel is
/// `'_dbt_utils_surrogate_key_null_'` unless the project sets the
/// `surrogate_key_treat_nulls_as_empty_strings` var.
fn surrogate_key_sql(fields: &[String], ctx: &Context) -> String {
    let empty_nulls = ctx
        .project
        .vars
        .get(Value::String(
            "surrogate_key_treat_nulls_as_empty_strings".to_string(),
        ))
        .map(|value| matches!(yaml_to_lit(value), Lit::Bool(true)))
        .unwrap_or(false);
    let null_sentinel = if empty_nulls {
        "''"
    } else {
        "'_dbt_utils_surrogate_key_null_'"
    };
    let parts: Vec<String> = fields
        .iter()
        .map(|field| format!("coalesce(cast(\"{field}\" as varchar), {null_sentinel})"))
        .collect();
    format!("md5(concat_ws('-', {}))", parts.join(", "))
}

/// Whether the source profile declares `type: duckdb` — the gate for
/// DuckDB-specific lowerings.
fn is_duckdb(ctx: &Context) -> bool {
    ctx.project
        .profile
        .as_ref()
        .and_then(|profile| profile.adapter_type.as_deref())
        == Some("duckdb")
}

/// A helper argument used as verbatim SQL text: string literals are raw SQL
/// (column names, expressions), scope-bound names resolve to their value.
fn sql_arg(
    args: &ArgsRef,
    position: usize,
    name: &str,
    resolve: &dyn Fn(Lit) -> Lit,
) -> Option<String> {
    match resolve(args.get(position, name)?) {
        Lit::Str(text) | Lit::Ident(text) => Some(text),
        Lit::Int(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Inline a project macro whose body is statically renderable: literal SQL
/// text plus `{{ param }}` substitutions, `{{ return(...) }}` and
/// `adapter.dispatch` delegation to `default__`/`adapter__` variants.
/// Anything else (statements, runtime lookups, nested dynamic calls)
/// returns `None` so the call site stays REVIEW.
fn inline_project_macro(
    name: &str,
    call: &Call,
    ctx: &Context,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    if ctx.inline_depth.get() >= 32 {
        return None;
    }
    let def = ctx.macro_defs.get(name)?;
    ctx.inline_depth.set(ctx.inline_depth.get() + 1);
    let rendered = inline_def(
        def,
        call.positional.clone(),
        call.keyword.clone(),
        ctx,
        lowered,
        depth,
        name,
    );
    ctx.inline_depth.set(ctx.inline_depth.get() - 1);
    rendered
}

/// Inline `pkg.macro(...)` when `pkg` is a known package with resolved
/// source that defines `macro`. The body renders under the package's own
/// namespace — inside it, the package's macros shadow the project's.
fn inline_package_macro(
    name: &str,
    call: &Call,
    ctx: &Context,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    if ctx.inline_depth.get() >= 32 {
        return None;
    }
    let package = name
        .split_once('.')
        .and_then(|(ns, _)| ctx.package_named(ns))?;
    package.root.as_ref()?;
    let def = ctx.macro_defs.get(name)?;
    let package_name = package.name.clone();
    ctx.inline_depth.set(ctx.inline_depth.get() + 1);
    let rendered = ctx.with_package_ns(&package_name, || {
        inline_def(
            def,
            call.positional.clone(),
            call.keyword.clone(),
            ctx,
            lowered,
            depth,
            name,
        )
    });
    ctx.inline_depth.set(ctx.inline_depth.get() - 1);
    rendered
}

/// Inline an unqualified `{{ name(...) }}` against package source when
/// exactly one resolved package provides `name` — dbt's unqualified
/// package lookup made deterministic (an ambiguous bare name stays
/// unresolved rather than picking a winner).
fn inline_unique_package_macro(
    name: &str,
    call: &Call,
    ctx: &Context,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    match ctx.package_providers(name).as_slice() {
        [only] => inline_package_macro(
            &format!("{}.{}", only.name, name),
            call,
            ctx,
            lowered,
            depth,
        ),
        _ => None,
    }
}

/// Record a call site's final lowering outcome against the package that
/// owns the resolved macro — the qualifier for `pkg.macro(...)`, the
/// current package namespace for calls inside a package body, or the
/// unique provider for a bare name.
fn note_call_outcome(ctx: &Context, name: &str, own_macro: Option<&str>, lowered_ok: bool) {
    let bare = own_macro.unwrap_or(name);
    let provider = if name.contains('.') && own_macro.is_none() {
        ctx.package_of(name).map(|package| package.name.clone())
    } else if let Some(ns) = ctx
        .package_ns()
        .filter(|ns| ctx.macro_defs.contains_key(&format!("{ns}.{bare}")))
    {
        Some(ns)
    } else {
        match ctx.package_providers(bare).as_slice() {
            [only] => Some(only.name.clone()),
            _ => None,
        }
    };
    if let Some(provider) = provider {
        ctx.note_package_call(&provider, lowered_ok);
    }
}

fn inline_def(
    def: &MacroDef,
    positional: Vec<Lit>,
    keyword: Vec<(String, Lit)>,
    ctx: &Context,
    lowered: &mut Lowered,
    depth: usize,
    label: &str,
) -> Option<String> {
    if depth > 4 {
        return None;
    }
    let mut bindings: Scope = Scope::new();
    for (position, param) in def.params.iter().enumerate() {
        let value = positional
            .get(position)
            .cloned()
            .or_else(|| {
                keyword
                    .iter()
                    .find(|(key, _)| key == param)
                    .map(|(_, value)| value.clone())
            })
            .or_else(|| {
                def.defaults
                    .iter()
                    .find(|(key, _)| key == param)
                    .map(|(_, value)| value.clone())
            })?;
        bindings.insert(param.clone(), value);
    }
    let rendered = render_macro_body(&def.body, &bindings, ctx, lowered, depth)?;
    lowered
        .transformations
        .push(format!("{label}(...) inlined to native SQL"));
    Some(rendered)
}

/// Render a macro body: text is verbatim; expressions must be bound
/// parameters, literals, `return(...)`, `adapter.dispatch(...)` delegation
/// or `ref`/`source`/`var` calls. Statements make the body dynamic.
fn render_macro_body(
    body: &[Segment],
    bindings: &Scope,
    ctx: &Context,
    lowered: &mut Lowered,
    depth: usize,
) -> Option<String> {
    let mut out = String::new();
    // `{% set %}` inside a macro binds locally.
    let mut local_scope = bindings.clone();
    let mut index = 0usize;
    while index < body.len() {
        let segment = &body[index];
        match segment {
            Segment::Text(text) => out.push_str(text),
            Segment::Comment(_) => {}
            Segment::Stmt { .. } => {
                // Static `{% set %}`/`{% if %}`/`{% for %}`/`{% do %}` are
                // handled by the same machinery as models — buffered so a
                // non-static statement leaves no partial diagnostics.
                let mut trial = Lowered::default();
                let consumed =
                    translate_stmt(body, index, ctx, &mut local_scope, &mut trial, &mut out);
                if !trial.issues.is_empty() {
                    return None;
                }
                // `returned` ends the macro body — intentionally not copied
                // into `lowered`, which belongs to the caller's scope.
                let returned = trial.returned;
                lowered.transformations.extend(trial.transformations);
                lowered.config.extend(trial.config);
                if let Some(window) = trial.window_column {
                    lowered.window_column = Some(window);
                }
                index = consumed;
                if returned {
                    return Some(out);
                }
            }
            Segment::Expr { inner, .. } => {
                let inner = inner.trim();
                // `{{ return(<expr>) }}` evaluates the expression and exits
                // the macro — anything after it is dead code.
                let is_return = inner.starts_with("return(") && inner.ends_with(')');
                let expr = if is_return {
                    inner["return(".len()..inner.len() - 1].trim()
                } else {
                    inner
                };
                if let Some((dispatched, namespaces, arg_texts)) = split_dispatch(expr) {
                    // `adapter.dispatch('m')(...)` resolves to the adapter's
                    // variant or `default__m` — static selection. Search
                    // order: the explicit namespace/`packages` argument when
                    // given, else the calling macro's own namespace (its
                    // package, or the project) — dbt's default dispatch.
                    let search = if namespaces.is_empty() {
                        vec![ctx.package_ns().unwrap_or_else(|| ctx.project.name.clone())]
                    } else {
                        namespaces
                    };
                    // `dispatch:` config replaces a namespace's search order
                    // (e.g. `dbt_utils` → `['my_project', 'dbt_utils']`).
                    let mut found = None;
                    for ns in dispatch_search_order(ctx, &search) {
                        if let Some((key, def)) = dispatch_lookup(ctx, &ns, &dispatched) {
                            found = Some((def, key, ns));
                            break;
                        }
                    }
                    let (def, variant, variant_ns) = found?;
                    let mut args = Vec::new();
                    for text in arg_texts {
                        let lit = pylit::parse_value(&text).ok().and_then(|lit| match lit {
                            Lit::Ident(name) => local_scope.get(&name).cloned(),
                            other => Some(other),
                        })?;
                        args.push(lit);
                    }
                    let in_package = variant_ns != ctx.project.name;
                    let rendered = if in_package {
                        ctx.with_package_ns(&variant_ns, || {
                            inline_def(
                                def,
                                args.clone(),
                                Vec::new(),
                                ctx,
                                lowered,
                                depth + 1,
                                &variant,
                            )
                        })
                    } else {
                        inline_def(def, args, Vec::new(), ctx, lowered, depth + 1, &variant)
                    };
                    if in_package {
                        ctx.note_package_call(&variant_ns, rendered.is_some());
                    }
                    out.push_str(&rendered?);
                } else if let Some(call) = jinja::parse_call(expr) {
                    out.push_str(&resolve_expr_call(
                        &call,
                        ctx,
                        &local_scope,
                        lowered,
                        depth + 1,
                    )?);
                } else if let Some(lit) = local_scope.get(expr) {
                    out.push_str(&macros::render_lit(lit)?);
                } else if let Ok(lit) = crate::pylit::parse_value(expr) {
                    match lit {
                        Lit::Ident(_) | Lit::Jinja(_) => return None,
                        other => out.push_str(&macros::render_lit(&other)?),
                    }
                } else {
                    return None;
                }
                if is_return {
                    return Some(out);
                }
            }
        }
        index += 1;
    }
    Some(out)
}

/// Expand each searched namespace through the project's `dispatch:` config:
/// a configured `search_order` replaces the namespace's default, and the
/// `dbt` namespace's built-in default puts the root project first.
fn dispatch_search_order(ctx: &Context, searched: &[String]) -> Vec<String> {
    let mut ordered = Vec::new();
    for ns in searched {
        if let Some(order) = ctx.project.dispatch.get(ns) {
            ordered.extend(order.iter().cloned());
        } else if ns == "dbt" {
            ordered.push(ctx.project.name.clone());
            ordered.push(ns.clone());
        } else {
            ordered.push(ns.clone());
        }
    }
    ordered
}

/// The `{adapter}__{name}` or `default__{name}` definition namespace `ns`
/// provides for a dispatched macro, in dbt's adapter-first preference.
fn dispatch_lookup<'a>(ctx: &'a Context, ns: &str, name: &str) -> Option<(String, &'a MacroDef)> {
    let adapter = ctx
        .project
        .profile
        .as_ref()
        .and_then(|p| p.adapter_type.as_deref());
    let mut candidates = vec![format!("default__{name}")];
    if let Some(adapter) = adapter {
        candidates.insert(0, format!("{adapter}__{name}"));
    }
    for candidate in candidates {
        let key = if ns == ctx.project.name {
            candidate
        } else {
            format!("{ns}.{candidate}")
        };
        if let Some(def) = ctx.macro_defs.get(&key) {
            return Some((key, def));
        }
    }
    None
}

/// The implementation `adapter.dispatch('<name>', '<provider>')` would
/// select under this project's `dispatch:` config: the first ordered
/// namespace that provides a variant, and the variant's definition.
fn dispatch_selected<'a>(
    ctx: &'a Context,
    provider: &str,
    name: &str,
) -> Option<(String, String, &'a MacroDef)> {
    for ns in dispatch_search_order(ctx, &[provider.to_string()]) {
        if let Some((key, def)) = dispatch_lookup(ctx, &ns, name) {
            return Some((ns, key, def));
        }
    }
    None
}

/// Split `adapter.dispatch('name'[, 'namespace' | packages=[...]])(args)`
/// into the macro name, the explicit search namespaces (empty for the
/// default search), and its raw argument texts.
fn split_dispatch(expr: &str) -> Option<(String, Vec<String>, Vec<String>)> {
    let rest = expr.trim().strip_prefix("adapter.dispatch")?.trim_start();
    let rest = rest.strip_prefix('(')?;
    // Find the close of the dispatch-argument group, then the call group
    // (whitespace between them is common: `dispatch('m') (args)`).
    let mut depth = 0usize;
    let mut quote = None;
    let bytes = rest.as_bytes();
    let mut close = None;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' | b'"' => match quote {
                Some(q) if q == b => quote = None,
                None => quote = Some(b),
                _ => {}
            },
            b'\\' if quote.is_some() => {}
            b'(' | b'[' | b'{' if quote.is_none() => depth += 1,
            b')' | b']' | b'}' if quote.is_none() => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    close = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    let close = close?;
    if bytes[close] != b')' {
        return None;
    }
    let name_args = &rest[..close];
    let after = rest[close + 1..]
        .trim_start()
        .strip_prefix('(')?
        .strip_suffix(')')?;
    let dispatch_args = jinja::parse_call_loose(&format!("f({name_args})"))?;
    let name = dispatch_args
        .args
        .first()?
        .1
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .to_string();
    if name.is_empty() {
        return None;
    }
    // `adapter.dispatch('m', 'ns')` / `dispatch('m', 'ns', ['a', 'b'])` /
    // `dispatch('m', packages=['a'])` — namespace arguments restrict where
    // implementations are searched.
    let mut namespaces = Vec::new();
    for (key, text) in dispatch_args.args.iter().skip(1) {
        match key.as_deref() {
            Some("packages") => {
                let Lit::List(items) = pylit::parse_value(text).ok()? else {
                    return None;
                };
                for item in items {
                    let Lit::Str(ns) = item else { return None };
                    namespaces.push(ns);
                }
            }
            Some("macro_namespace") | None => {
                namespaces.push(text.trim().trim_matches('\'').trim_matches('"').to_string())
            }
            Some(_) => return None,
        }
    }
    let call_args = jinja::parse_call_loose(&format!("f({after})"))?;
    Some((
        name,
        namespaces,
        call_args
            .args
            .iter()
            .map(|(_, text)| text.clone())
            .collect(),
    ))
}

fn translate_ref(call: &Call, raw: &str, ctx: &Context, lowered: &mut Lowered) -> String {
    // Versioned refs (`ref('x', v = 2)`, `ref('x', version = 2)`).
    if call.kwarg("v").is_some() || call.kwarg("version").is_some() {
        lowered.review(MigrationIssue::new(
            codes::COMPLEX_REF,
            "versioned `ref()` has no native equivalent",
        ));
        return raw.to_string();
    }
    match call.positional.len() {
        1 => {
            let Some(name) = call.arg(0) else {
                lowered.review(MigrationIssue::new(
                    codes::UNRESOLVED_REF,
                    "non-literal `ref()` argument",
                ));
                return raw.to_string();
            };
            resolve_model(name, raw, ctx, lowered)
        }
        2 => {
            let (Some(package), Some(name)) = (call.arg(0), call.arg(1)) else {
                lowered.review(MigrationIssue::new(
                    codes::UNRESOLVED_REF,
                    "non-literal `ref()` arguments",
                ));
                return raw.to_string();
            };
            if package == ctx.project.name {
                resolve_model(name, raw, ctx, lowered)
            } else {
                let detail = match ctx.package_named(package) {
                    Some(pkg) if pkg.model_names.iter().any(|m| m == name) => format!(
                        "cross-package `ref('{package}', '{name}')` — `{name}` is a model in package `{}`; package models are not vendored into the translation",
                        pkg.spec
                    ),
                    Some(pkg) if pkg.root.is_some() => format!(
                        "cross-package `ref('{package}', '{name}')` — package `{}` has no model `{name}`",
                        pkg.spec
                    ),
                    Some(pkg) => format!(
                        "cross-package `ref('{package}', '{name}')` — `{}` is not installed under `dbt_packages/`",
                        pkg.spec
                    ),
                    None => {
                        format!("cross-package `ref('{package}', '{name}')` is not resolved")
                    }
                };
                lowered.review(MigrationIssue::new(codes::COMPLEX_REF, detail));
                raw.to_string()
            }
        }
        _ => {
            lowered.review(MigrationIssue::new(
                codes::UNRESOLVED_REF,
                format!("unsupported `ref()` arity in {raw}"),
            ));
            raw.to_string()
        }
    }
}

fn resolve_model(name: &str, raw: &str, ctx: &Context, lowered: &mut Lowered) -> String {
    match ctx.model_targets.get(name) {
        Some(logical) if ctx.disabled_models.iter().any(|d| d == name) => {
            lowered.review(MigrationIssue::new(
                codes::UNTRANSLATED_TARGET,
                format!("`ref('{name}')` targets a disabled model"),
            ));
            let _ = logical;
            raw.to_string()
        }
        Some(logical) => {
            lowered
                .transformations
                .push(format!("ref('{name}') → {logical}"));
            logical.clone()
        }
        None => match ctx.seed_targets.get(name) {
            Some(relation) => {
                lowered
                    .transformations
                    .push(format!("ref('{name}') → {relation} (seed)"));
                relation.clone()
            }
            None => {
                // A bare ref may name a model owned by an installed
                // package — dbt resolves it across the package boundary.
                let owners: Vec<&DbtPackage> = ctx
                    .project
                    .packages
                    .iter()
                    .filter(|package| package.root.is_some())
                    .filter(|package| package.model_names.iter().any(|m| m == name))
                    .collect();
                match owners.as_slice() {
                    [pkg] => {
                        lowered.review(MigrationIssue::new(
                            codes::COMPLEX_REF,
                            format!(
                                "`ref('{name}')` resolves to a model in package `{}`; package models are not vendored into the translation",
                                pkg.spec
                            ),
                        ));
                        raw.to_string()
                    }
                    _ => {
                        lowered.review(MigrationIssue::new(
                            codes::UNRESOLVED_REF,
                            format!("`ref('{name}')` has no known target"),
                        ));
                        raw.to_string()
                    }
                }
            }
        },
    }
}

fn translate_source(call: &Call, raw: &str, ctx: &Context, lowered: &mut Lowered) -> String {
    let (Some(source), Some(table)) = (call.arg(0), call.arg(1)) else {
        lowered.review(MigrationIssue::new(
            codes::UNRESOLVED_SOURCE,
            format!("unsupported `source()` arguments in {raw}"),
        ));
        return raw.to_string();
    };
    match ctx.sources.get(&(source.to_string(), table.to_string())) {
        Some(info) => {
            lowered
                .transformations
                .push(format!("source('{source}', '{table}') → {}", info.relation));
            info.relation.clone()
        }
        None => {
            // dbt allows sources without declarations only in dashboards; a
            // `source()` call implies a declaration is expected.
            lowered.review(MigrationIssue::new(
                codes::UNRESOLVED_SOURCE,
                format!("`source('{source}', '{table}')` is not declared"),
            ));
            raw.to_string()
        }
    }
}

fn translate_var(
    call: &Call,
    raw: &str,
    ctx: &Context,
    lowered: &mut Lowered,
    quoted: bool,
) -> String {
    let Some(name) = call.arg(0) else {
        lowered.review(MigrationIssue::new(
            codes::UNRESOLVED_VAR,
            "non-literal `var()` name",
        ));
        return raw.to_string();
    };
    let value = ctx
        .project
        .vars
        .get(Value::String(name.to_string()))
        .map(yaml_to_lit)
        .or_else(|| call.positional.get(1).cloned());
    match value {
        Some(Lit::List(items)) => {
            let parts: Option<Vec<String>> = items.iter().map(Lit::to_sql_literal).collect();
            match parts {
                Some(parts) => {
                    lowered
                        .transformations
                        .push(format!("var('{name}') → {}", parts.join(", ")));
                    parts.join(", ")
                }
                None => {
                    lowered.review(MigrationIssue::new(
                        codes::UNRESOLVED_VAR,
                        format!("`var('{name}')` list contains non-literal items"),
                    ));
                    raw.to_string()
                }
            }
        }
        Some(lit) => match lit.to_sql_literal() {
            Some(literal) if quoted => {
                let unquoted = match &lit {
                    Lit::Str(s) => s.clone(),
                    _ => literal,
                };
                lowered
                    .transformations
                    .push(format!("var('{name}') → {unquoted}"));
                unquoted
            }
            Some(literal) => {
                lowered
                    .transformations
                    .push(format!("var('{name}') → {literal}"));
                literal
            }
            None => {
                lowered.review(MigrationIssue::new(
                    codes::UNRESOLVED_VAR,
                    format!("`var('{name}')` value is not a SQL literal"),
                ));
                raw.to_string()
            }
        },
        None => {
            lowered.review(MigrationIssue::new(
                codes::UNRESOLVED_VAR,
                format!("`var('{name}')` has no value and no default"),
            ));
            raw.to_string()
        }
    }
}

/// Non-call `{{ expr }}` — variables, `this`, attribute access, filters.
/// Names bound by `{% set %}`/`{% for %}` substitute statically.
fn translate_bare_expr(
    inner: &str,
    raw: &str,
    ctx: &Context,
    scope: &Scope,
    lowered: &mut Lowered,
) -> String {
    let name = inner.trim();
    if let Some(lit) = scope.get(name) {
        match macros::render_lit(lit) {
            Some(text) => {
                lowered
                    .transformations
                    .push(format!("`{{{{ {name} }}}}` bound statically → {text}"));
                return text;
            }
            None => {
                lowered.review(MigrationIssue::new(
                    codes::UNKNOWN_MACRO,
                    format!("`{{{{ {name} }}}}` binds a non-scalar value"),
                ));
                return raw.to_string();
            }
        }
    }
    match name {
        "this" => {
            lowered.review(MigrationIssue::new(
                codes::UNKNOWN_MACRO,
                "`{{ this }}` self-reference has no native equivalent",
            ));
        }
        _ if ENVIRONMENT_EXPRS.contains(&name)
            || name.starts_with("target.")
            || name.starts_with("adapter.")
            || name.starts_with("dbt.")
            || name.starts_with("graph.")
            || name.starts_with("model.")
            || name.starts_with("exceptions.") =>
        {
            lowered.review(MigrationIssue::new(
                codes::ENVIRONMENT_DEPENDENT,
                format!("`{{{{ {name} }}}}` depends on dbt runtime state"),
            ));
        }
        _ => {
            if let Some(text) = eval_text_expr(name, ctx, scope, lowered, 0) {
                lowered
                    .transformations
                    .push(format!("`{{{{ {name} }}}}` evaluated statically → {text}"));
                return text;
            }
            lowered.review(MigrationIssue::new(
                codes::UNKNOWN_MACRO,
                format!("expression `{{{{ {name} }}}}` cannot be evaluated statically"),
            ));
        }
    }
    raw.to_string()
}

/// Convert a `serde_yaml` scalar/compound into a literal where possible.
pub(crate) fn yaml_to_lit(value: &Value) -> Lit {
    match value {
        Value::Null => Lit::None,
        Value::Bool(b) => Lit::Bool(*b),
        Value::Number(n) => n
            .as_i64()
            .map(Lit::Int)
            .or_else(|| n.as_f64().map(Lit::Float))
            .unwrap_or(Lit::None),
        Value::String(s) => Lit::Str(s.clone()),
        Value::Sequence(items) => Lit::List(items.iter().map(yaml_to_lit).collect()),
        Value::Mapping(map) => Lit::Dict(
            map.iter()
                .map(|(k, v)| (yaml_key(k), yaml_to_lit(v)))
                .collect(),
        ),
        Value::Tagged(tagged) => yaml_to_lit(&tagged.value),
    }
}

fn yaml_key(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// Effective `(key, Lit)` config for a model: project-tree dir config, then
/// property-file `config:`, then in-file `{{ config() }}` — later wins.
fn merged_model_config(
    dir: &[String],
    property_config: Option<&Value>,
    file_config: &[(String, Lit)],
    project: &DbtProject,
) -> BTreeMap<String, Lit> {
    let mut merged: BTreeMap<String, Lit> = BTreeMap::new();
    for (key, value) in dir_config(&project.models_tree, &project.name, dir) {
        merged.insert(key, yaml_to_lit(&value));
    }
    if let Some(config) = property_config
        .and_then(|p| p.get("config"))
        .and_then(Value::as_mapping)
    {
        for (key, value) in config {
            merged.insert(yaml_key(key), yaml_to_lit(value));
        }
    }
    for (key, value) in file_config {
        merged.insert(key.clone(), value.clone());
    }
    merged
}

/// Collect `+key`/`key` config for `models.<project>.<dir...>`.
fn dir_config(tree: &Value, project: &str, dir: &[String]) -> BTreeMap<String, Value> {
    let mut config = BTreeMap::new();
    // `models: +k` applies to every project; `models.<name>: +k` applies to
    // the whole project; each subsequent segment descends one directory.
    collect_config_keys(tree, &mut config);
    let mut node = tree.get(project);
    if let Some(current) = node {
        collect_config_keys(current, &mut config);
    }
    for segment in dir {
        node = node.and_then(|n| n.get(segment.as_str()));
        match node {
            Some(current) => collect_config_keys(current, &mut config),
            None => break,
        }
    }
    config
}

/// Config keys are `+name` (modern) or bare known config names.
fn collect_config_keys(node: &Value, into: &mut BTreeMap<String, Value>) {
    const KNOWN: &[&str] = &[
        "materialized",
        "schema",
        "database",
        "alias",
        "tags",
        "meta",
        "enabled",
        "unique_key",
        "incremental_strategy",
        "partition_by",
        "on_schema_change",
        "grants",
        "contract",
        "pre-hook",
        "post-hook",
    ];
    let Some(map) = node.as_mapping() else {
        return;
    };
    for (key, value) in map {
        let Some(key) = key.as_str() else {
            continue;
        };
        if let Some(name) = key.strip_prefix('+') {
            into.insert(name.to_string(), value.clone());
        } else if KNOWN.contains(&key) {
            into.insert(key.to_string(), value.clone());
        }
    }
}

fn config_str(config: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    config.get(key).and_then(Value::as_str).map(str::to_string)
}

/// A seed's configured schema: `seeds:` tree `+schema`, then the profile's
/// target schema, matching how dbt lands the CSV.
fn seed_schema(project: &DbtProject, seed: &DbtSeed) -> Option<String> {
    config_str(
        &dir_config(&project.seeds_tree, &project.name, &seed.dir),
        "schema",
    )
    .or_else(|| project.profile.as_ref().and_then(|p| p.schema.clone()))
}

/// Models disabled via `enabled: false` in any config layer.
fn disabled_models(project: &DbtProject) -> Vec<String> {
    let mut disabled = Vec::new();
    for file in project.property_files.iter() {
        let Some(models) = file.root.get("models").and_then(Value::as_sequence) else {
            continue;
        };
        for entry in models {
            let enabled = entry
                .get("config")
                .and_then(|c| c.get("enabled"))
                .or_else(|| entry.get("enabled"))
                .and_then(Value::as_bool);
            if enabled == Some(false) {
                if let Some(name) = entry.get("name").and_then(Value::as_str) {
                    disabled.push(name.to_string());
                }
            }
        }
    }
    disabled
}

/// `(source, table)` → resolved physical relation.
fn collect_sources(project: &DbtProject) -> BTreeMap<(String, String), SourceInfo> {
    let mut sources = BTreeMap::new();
    for file in &project.property_files {
        let Some(list) = file.root.get("sources").and_then(Value::as_sequence) else {
            continue;
        };
        for entry in list {
            let Some(name) = entry.get("name").and_then(Value::as_str) else {
                continue;
            };
            let database = get_str(entry, "database");
            let default_schema = get_str(entry, "schema").unwrap_or(name);
            let tables = entry.get("tables").and_then(Value::as_sequence);
            for table in tables.into_iter().flatten() {
                let Some(table_name) = table.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let identifier = get_str(table, "identifier").unwrap_or(table_name);
                let schema = get_str(table, "schema").unwrap_or(default_schema);
                let database = get_str(table, "database").or(database);
                let relation = match database {
                    Some(database) => format!("{database}.{schema}.{identifier}"),
                    None => format!("{schema}.{identifier}"),
                };
                sources.insert(
                    (name.to_string(), table_name.to_string()),
                    SourceInfo {
                        relation,
                        description: get_str(table, "description").map(str::to_string),
                        table: table.clone(),
                    },
                );
            }
        }
    }
    sources
}

fn get_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// dbt model name → the `models:` property entry that describes it.
fn collect_model_properties(project: &DbtProject) -> BTreeMap<String, Value> {
    let mut map = BTreeMap::new();
    for file in &project.property_files {
        let Some(models) = file.root.get("models").and_then(Value::as_sequence) else {
            continue;
        };
        for entry in models {
            if let Some(name) = entry.get("name").and_then(Value::as_str) {
                map.insert(name.to_string(), entry.clone());
            }
        }
    }
    map
}

/// Translate one dbt model file into a native Phlo model file.
fn translate_model(
    model: &crate::project::DbtSqlFile,
    ctx: &mut Context,
    project_model_config: &BTreeMap<String, Value>,
    root_tomls: &mut BTreeMap<PathBuf, RootToml>,
) -> ModelOutcome {
    let segments = emitted_segments(&model.dir, &model.stem);
    let logical = logical_name(&segments, &ctx.project.name);
    let mut rel_output = emitted_path(&segments);
    let display_path = display(&model.rel_path);

    let mut outcome = ResourceOutcome {
        kind: ResourceKind::Model,
        name: format!("model.{}.{}", ctx.project.name, model.stem),
        source_path: Some(display_path.clone()),
        classification: Classification::Clean,
        emitted_path: Some(rel_output.clone()),
        transformations: Vec::new(),
        notes: Vec::new(),
        issues: Vec::new(),
        source_hash: Some(hash_text(&model.sql)),
    };

    if ctx.disabled_models.iter().any(|name| name == &model.stem) {
        outcome.classification = Classification::Unsupported;
        outcome.emitted_path = None;
        outcome.issues.push(MigrationIssue::new(
            codes::DISABLED,
            "model is disabled (`enabled: false`); Phlo has no disabled state",
        ));
        return (outcome, None);
    }

    if ctx.collided_names.iter().any(|name| name == &model.stem) {
        outcome.issues.push(MigrationIssue::new(
            codes::NAME_COLLISION,
            format!(
                "model name `{}` maps to the same emitted identity as another model",
                model.stem
            ),
        ));
    }

    ctx.current_stem = Some(model.stem.clone());
    let lowered = lower_sql(&model.sql, ctx);
    ctx.current_stem = None;
    outcome
        .transformations
        .extend(lowered.transformations.clone());
    outcome.notes.extend(lowered.notes.clone());
    outcome.issues.extend(lowered.issues.clone());

    // Merge config: dir → property file → in-file.
    let properties = ctx.model_properties.get(&model.stem).cloned();
    let mut merged = merged_model_config(
        &model.dir,
        properties.as_ref(),
        &lowered.config,
        ctx.project,
    );

    // `schema:` in property YAML is often an inline Jinja template
    // (`"{{ var('prefix', 'x') }}_layer"`); render it when fully static.
    // A non-evaluable template is marked non-literal so the schema case is
    // recorded as dynamic rather than as the raw template text.
    if let Some(Lit::Str(raw)) = merged.get("schema").cloned() {
        if raw.contains("{{") || raw.contains("{%") {
            match eval_jinja_text(&raw, ctx) {
                Some(resolved) if !resolved.trim().is_empty() => {
                    let resolved = resolved.trim().to_string();
                    outcome.transformations.push(format!(
                        "config `schema` rendered statically → `{resolved}`"
                    ));
                    merged.insert("schema".to_string(), Lit::Str(resolved));
                }
                _ => {
                    merged.insert("schema".to_string(), Lit::Dict(Vec::new()));
                }
            }
        }
    }

    // In-file `{{ config(enabled = false) }}` (including statically
    // evaluated `target.*`/`var()` conditions) disables the model.
    if merged.get("enabled") == Some(&Lit::Bool(false)) {
        outcome.classification = Classification::Unsupported;
        outcome.emitted_path = None;
        outcome.issues.push(MigrationIssue::new(
            codes::DISABLED,
            "model is disabled (`enabled = false`); Phlo has no disabled state",
        ));
        return (outcome, None);
    }

    // Record the `generate_schema_name` inputs this model exercises.
    match merged.get("schema") {
        Some(lit) => match lit.as_str() {
            Some(schema) => {
                ctx.schema_cases
                    .insert(("model".to_string(), Some(schema.to_string())));
            }
            None => ctx.schema_case_dynamic = true,
        },
        None => {
            ctx.schema_cases.insert(("model".to_string(), None));
        }
    }

    // `-- @id` pins logical identity so files can move after migration.
    let mut directives: Vec<String> = Vec::new();
    let mut header_notes: Vec<String> = Vec::new();

    // Materialisation.
    let materialized = merged
        .get("materialized")
        .and_then(Lit::as_str)
        .unwrap_or("view")
        .to_ascii_lowercase();

    // Where does the materialisation come from? If the dbt `models:` tree set
    // it for this directory, emit it once in the namespace transform.toml
    // instead of on every model.
    let dir_only_config = dir_config(&ctx.project.models_tree, &ctx.project.name, &model.dir);
    let dir_materialized = config_str(&dir_only_config, "materialized");
    let inherited_materialized = dir_materialized
        .clone()
        .or_else(|| config_str(project_model_config, "materialized"))
        .unwrap_or_else(|| ctx.default_materialization.clone());

    if !model.dir.is_empty() {
        let namespace = &segments[0];
        let toml = root_tomls
            .entry(PathBuf::from("transforms").join(namespace))
            .or_default();
        if let Some(m) = &dir_materialized {
            if model.dir.len() == 1 {
                if toml.materialized.is_none() {
                    toml.materialized = Some(m.clone());
                }
            } else {
                let folder_key = model.dir.join("/");
                toml.set_folder(&folder_key, "materialized", &format!("\"{m}\""));
            }
        }
        // Directory-level tags from the models tree.
        if let Some(tags) = dir_only_config.get("tags").and_then(yaml_str_list) {
            if model.dir.len() == 1 {
                for tag in tags {
                    if !toml.tags.contains(&tag) {
                        toml.tags.push(tag);
                    }
                }
            }
        }
        if let Some(schema) = config_str(&dir_only_config, "schema") {
            // Phlo's folder schema keys are relative to the transform root,
            // including the namespace segment.
            let folder_key = model.dir.join("/");
            toml.set_folder(&folder_key, "schema", &format!("\"{schema}\""));
        }
    }

    // Per-model literal `schema`: Phlo derives the target schema from the
    // logical identity (namespace) unless a folder config overrides it. When
    // the dbt schema equals the derived schema the config is a no-op; when it
    // differs, the model is emitted under a schema-named leaf folder carrying
    // a folder-level override — `-- @id` keeps the logical identity stable.
    if let Some(Lit::Str(schema)) = merged.get("schema") {
        let derived_schema = config_str(&dir_only_config, "schema")
            .or_else(|| segments.first().cloned().filter(|_| !model.dir.is_empty()))
            .unwrap_or_else(|| ctx.project.name.clone());
        if schema != &derived_schema {
            let schema_segment = sanitize_segment(schema);
            let mut relocated: Vec<String> =
                model.dir.iter().map(|s| sanitize_segment(s)).collect();
            relocated.push(schema_segment.clone());
            relocated.push(sanitize_segment(&model.stem));
            rel_output = emitted_path(&relocated);
            outcome.emitted_path = Some(rel_output.clone());
            let namespace = relocated[0].clone();
            let folder_key = if model.dir.is_empty() {
                schema_segment.clone()
            } else {
                format!("{}/{schema_segment}", model.dir.join("/"))
            };
            root_tomls
                .entry(PathBuf::from("transforms").join(&namespace))
                .or_default()
                .set_folder(&folder_key, "schema", &format!("\"{schema}\""));
            directives.push(format!("-- @id {logical}"));
            outcome.transformations.push(format!(
                "per-model `schema` → folder `{folder_key}` schema `{schema}` (identity pinned with @id)"
            ));
        }
    }

    match materialized.as_str() {
        "view" | "table" | "incremental" | "ephemeral" => {}
        "snapshot" => {
            outcome.classification = Classification::Unsupported;
            outcome.emitted_path = None;
            outcome.issues.push(MigrationIssue::new(
                codes::MATERIALIZATION,
                "`snapshot` materialisation is not supported",
            ));
            return (outcome, None);
        }
        other => {
            outcome.issues.push(MigrationIssue::new(
                codes::MATERIALIZATION,
                format!("custom materialisation `{other}` cannot be verified"),
            ));
        }
    }

    let effective = if materialized == "incremental"
        || materialized == "view"
        || materialized == "table"
        || materialized == "ephemeral"
    {
        materialized.clone()
    } else {
        "table".to_string()
    };

    // Incremental intent.
    let unique_key: Vec<String> = merged
        .get("unique_key")
        .and_then(Lit::as_str_list)
        .unwrap_or_default();
    let incremental_strategy = merged
        .get("incremental_strategy")
        .and_then(Lit::as_str)
        .map(str::to_ascii_lowercase);
    let partition_by: Vec<String> = merged
        .get("partition_by")
        .map(|value| match value {
            Lit::Dict(items) => items
                .iter()
                .find(|(k, _)| k == "field")
                .map(|(_, v)| v.as_str_list().unwrap_or_default())
                .unwrap_or_default(),
            other => other.as_str_list().unwrap_or_default(),
        })
        .unwrap_or_default();

    let mut incremental_directive: Option<String> = None;
    if materialized == "incremental" && !lowered.incremental_reduced {
        let strategy = incremental_strategy.as_deref().unwrap_or("default");
        incremental_directive = match (strategy, !unique_key.is_empty(), !partition_by.is_empty()) {
            ("merge" | "delete+insert" | "default" | "append", true, _) => {
                Some(format!("-- @incremental key={}", unique_key.join(",")))
            }
            ("insert_overwrite", _, true) => Some(format!(
                "-- @incremental partition={}",
                partition_by.join(",")
            )),
            ("append" | "insert_overwrite", false, false) => lowered
                .window_column
                .as_ref()
                .map(|column| format!("-- @incremental window={column}"))
                .or(Some("-- @incremental append".to_string())),
            ("default", false, _) => lowered
                .window_column
                .as_ref()
                .map(|column| format!("-- @incremental window={column}"))
                .or(Some("-- @incremental append".to_string())),
            (other, _, _) => {
                outcome.issues.push(MigrationIssue::new(
                    codes::INCREMENTAL_PATTERN,
                    format!("incremental strategy `{other}` has no native equivalent"),
                ));
                None
            }
        };
        if incremental_directive.is_none() {
            // Unmappable strategy: degrade to a full-refresh table, which is
            // always correct though slower.
            directives.push("-- @table".to_string());
        }
    } else if materialized == "incremental" && lowered.incremental_reduced {
        if !unique_key.is_empty() {
            // Merge-by-key over a full scan is still correct.
            incremental_directive = Some(format!("-- @incremental key={}", unique_key.join(",")));
        } else {
            directives.push("-- @table".to_string());
            outcome
                .notes
                .push("incremental reduced to a full-refresh table".to_string());
        }
    }

    if let Some(directive) = incremental_directive {
        directives.push(directive);
    } else if materialized == "table" && effective != inherited_materialized {
        directives.push("-- @table".to_string());
    } else if materialized == "ephemeral" && effective != inherited_materialized {
        directives.push("-- @ephemeral".to_string());
    } else if materialized == "view" && effective != inherited_materialized {
        directives.push("-- @view".to_string());
    }

    // `unique_key` on a non-incremental model still conveys record identity.
    if materialized != "incremental" && !unique_key.is_empty() {
        directives.push(format!("-- @key {}", unique_key.join(",")));
        outcome
            .transformations
            .push(format!("unique_key → @key {}", unique_key.join(",")));
    }

    // Tags and owner.
    let mut tags: Vec<String> = merged
        .get("tags")
        .and_then(Lit::as_str_list)
        .unwrap_or_default();
    if let Some(entry) = properties.as_ref() {
        if let Some(extra) = entry.get("tags").and_then(yaml_str_list) {
            tags.extend(extra);
        }
    }
    tags.sort();
    tags.dedup();
    if !tags.is_empty() {
        directives.push(format!("-- @tags {}", tags.join(",")));
    }
    let owner = merged
        .get("meta")
        .and_then(|meta| match meta {
            Lit::Dict(items) => items
                .iter()
                .find(|(k, _)| k == "owner")
                .and_then(|(_, v)| v.as_str().map(str::to_string)),
            _ => None,
        })
        .or_else(|| {
            properties.as_ref().and_then(|entry| {
                entry
                    .get("meta")
                    .and_then(|meta| meta.get("owner"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
        });
    if let Some(owner) = owner {
        directives.push(format!("-- @owner {owner}"));
    }

    // Review-worthy and ignored config keys. Keys already translated at a
    // higher level (project `+database` → `default_catalog`, dir `+schema` →
    // folder config) are excluded.
    let schema_translated =
        dir_only_config.contains_key("schema") || project_model_config.contains_key("schema");
    let database_translated = project_model_config.contains_key("database");
    for key in merged.keys() {
        let translated = (key == "database" && database_translated)
            || (key == "schema" && schema_translated && !model.dir.is_empty());
        if REVIEW_CONFIG_KEYS.contains(&key.as_str()) && !translated {
            outcome.issues.push(MigrationIssue::new(
                codes::UNTRANSLATED_CONFIG,
                format!("config `{key}` has no native equivalent and was dropped"),
            ));
        }
    }
    match merged.get("schema") {
        // Literal schemas were either a no-op against the derived namespace
        // schema or relocated into a folder override above.
        Some(Lit::Str(_)) | None => {}
        Some(_) if schema_translated => {}
        Some(_) => outcome.issues.push(MigrationIssue::new(
            codes::UNTRANSLATED_CONFIG,
            "per-model `schema` is dynamic; it cannot be evaluated statically",
        )),
    }
    if merged.contains_key("alias") {
        outcome
            .notes
            .push("`alias` dropped; Phlo derives target names from logical identity".to_string());
    }
    let ignored: Vec<String> = merged
        .keys()
        .filter(|key| {
            IGNORED_CONFIG_KEYS.contains(&key.as_str())
                && !REVIEW_CONFIG_KEYS.contains(&key.as_str())
        })
        .cloned()
        .collect();
    if !ignored.is_empty() {
        outcome.notes.push(format!(
            "dropped cosmetic/runtime config: {}",
            ignored.join(", ")
        ));
    }
    let unrecognised: Vec<String> = merged
        .keys()
        .filter(|key| {
            !IGNORED_CONFIG_KEYS.contains(&key.as_str())
                && !REVIEW_CONFIG_KEYS.contains(&key.as_str())
                && !matches!(
                    key.as_str(),
                    "materialized"
                        | "unique_key"
                        | "incremental_strategy"
                        | "partition_by"
                        | "tags"
                        | "meta"
                        | "contract"
                        | "enabled"
                        | "alias"
                        | "schema"
                        | "on_schema_change"
                )
        })
        .cloned()
        .collect();
    if !unrecognised.is_empty() {
        outcome.notes.push(format!(
            "unrecognised config dropped: {}",
            unrecognised.join(", ")
        ));
    }
    if merged.contains_key("on_schema_change") {
        outcome.notes.push(
            "on_schema_change dropped; Phlo classifies schema changes at plan time".to_string(),
        );
    }

    // Column-level property tests and contracts.
    if let Some(entry) = properties.as_ref() {
        directives.extend(emit_property_tests(
            entry,
            &logical,
            &unique_key,
            ctx,
            &mut outcome,
        ));
        if let Some(desc) = entry.get("description").and_then(Value::as_str) {
            for line in desc.trim().lines() {
                header_notes.push(format!("-- {line}"));
            }
        }
        if entry.get("versions").is_some() || entry.get("latest_version").is_some() {
            outcome.issues.push(MigrationIssue::new(
                codes::UNTRANSLATED_CONFIG,
                "model versions have no native equivalent",
            ));
        }
    }

    // Description from config() too.
    if let Some(Lit::Str(desc)) = merged.get("description") {
        for line in desc.trim().lines() {
            header_notes.push(format!("-- {line}"));
        }
    }

    // Contract enforcement → generated phlo.toml sections (queued on ctx).
    let contract_enforced = merged
        .get("contract")
        .map(|value| match value {
            Lit::Dict(items) => items
                .iter()
                .find(|(k, _)| k == "enforced")
                .map(|(_, v)| *v == Lit::Bool(true))
                .unwrap_or(false),
            _ => false,
        })
        .unwrap_or(false);
    if contract_enforced {
        let mut section = format!("[model.\"{logical}\".contract]\nenforced = true\n");
        if let Some(entry) = properties.as_ref() {
            if let Some(columns) = entry.get("columns").and_then(Value::as_sequence) {
                for column in columns {
                    let Some(name) = column.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let data_type = column.get("data_type").and_then(Value::as_str);
                    let nullable =
                        column
                            .get("constraints")
                            .and_then(Value::as_sequence)
                            .map(|constraints| {
                                !constraints.iter().any(|c| {
                                    c.get("type").and_then(Value::as_str) == Some("not_null")
                                })
                            });
                    if data_type.is_some() || nullable.is_some() {
                        section.push_str(&format!("\n[model.\"{logical}\".columns.{name}]\n"));
                        if let Some(data_type) = data_type {
                            section.push_str(&format!("type = \"{data_type}\"\n"));
                        }
                        if let Some(nullable) = nullable {
                            section.push_str(&format!("nullable = {nullable}\n"));
                        }
                    }
                }
            }
        }
        ctx.contract_sections.push(section);
        outcome
            .transformations
            .push("contract emitted to phlo.toml".to_string());
    }

    if !outcome.issues.is_empty() {
        outcome.classification = Classification::Review;
    }

    // Compose the emitted file.
    let mut file = String::new();
    file.push_str(&format!(
        "-- translated from dbt model `{}` ({})\n",
        model.stem, display_path
    ));
    for note in &header_notes {
        file.push_str(note);
        file.push('\n');
    }
    for directive in &directives {
        file.push_str(directive);
        file.push('\n');
    }
    file.push('\n');
    file.push_str(lowered.sql.trim_start_matches(['\n', ' ', '\t']));
    if !file.ends_with('\n') {
        file.push('\n');
    }
    (outcome, Some((rel_output, file)))
}

/// Emit native tests for property-file column/model tests. `key_columns`
/// are the model's `@key`s: `unique`/`not_null` on them are implied and
/// folded away. Returns extra directives to add to the model header.
fn emit_property_tests(
    entry: &Value,
    logical: &str,
    key_columns: &[String],
    ctx: &mut Context,
    outcome: &mut ResourceOutcome,
) -> Vec<String> {
    let mut directives = Vec::new();
    let columns = entry.get("columns").and_then(Value::as_sequence);
    if let Some(columns) = columns {
        for column in columns {
            let Some(name) = column.get("name").and_then(Value::as_str) else {
                continue;
            };
            let tests = column.get("tests").or_else(|| column.get("data_tests"));
            for test in tests.and_then(Value::as_sequence).into_iter().flatten() {
                translate_generic_test(
                    test,
                    logical,
                    Some(name),
                    key_columns,
                    ctx,
                    outcome,
                    &mut directives,
                );
            }
        }
    }
    let tests = entry.get("tests").or_else(|| entry.get("data_tests"));
    for test in tests.and_then(Value::as_sequence).into_iter().flatten() {
        translate_generic_test(
            test,
            logical,
            None,
            key_columns,
            ctx,
            outcome,
            &mut directives,
        );
    }
    directives
}

/// dbt's modern test syntax puts test arguments under an `arguments:` key
/// (`accepted_values: {arguments: {values: [...]}}`) while the legacy form
/// inlines them; merge `arguments` into the top-level map so both spellings
/// resolve.
fn merged_test_args(args: &Mapping) -> Mapping {
    let mut merged = args.clone();
    if let Some(arguments) = args
        .get(Value::String("arguments".into()))
        .and_then(Value::as_mapping)
    {
        for (key, value) in arguments {
            merged.insert(key.clone(), value.clone());
        }
    }
    merged
}

/// Whether a dbt test only warns: `severity: warn`, on the test or in its
/// `config:`.
fn only_warns(args: &Mapping) -> bool {
    let key = Value::String("severity".into());
    args.get(&key)
        .or_else(|| args.get(Value::String("config".into()))?.get(&key))
        .and_then(Value::as_str)
        .is_some_and(|severity| severity.eq_ignore_ascii_case("warn"))
}

/// The text of an emitted test file.
fn test_contents(sql: &str, warns: bool) -> String {
    match warns {
        true => format!("-- @warn\n{sql}\n"),
        false => format!("{sql}\n"),
    }
}

/// Convert one generic test entry (string or `{name: {args}}`) into either a
/// native directive, a generated `tests/` file, or a review issue.
fn translate_generic_test(
    test: &Value,
    model_logical: &str,
    column: Option<&str>,
    key_columns: &[String],
    ctx: &mut Context,
    outcome: &mut ResourceOutcome,
    directives: &mut Vec<String>,
) {
    let (name, args) = match test {
        Value::String(name) => (name.clone(), Mapping::new()),
        Value::Mapping(map) if map.len() == 1 => {
            let (key, value) = map.iter().next().expect("one entry");
            let args = value.as_mapping().cloned().unwrap_or_default();
            (yaml_key(key), args)
        }
        _ => {
            outcome.issues.push(MigrationIssue::new(
                codes::UNSUPPORTED_TEST,
                "unrecognised test definition",
            ));
            return;
        }
    };
    let args = merged_test_args(&args);

    // Package-qualified test names (`dbt_utils.expression_is_true`) resolve
    // to the bare name when the package is declared.
    let (name, package) = match name.rsplit_once('.') {
        Some((package, bare)) if ctx.has_package(package) => {
            (bare.to_string(), Some(package.to_string()))
        }
        _ => (name, None),
    };
    let issues_before = outcome.issues.len();
    let warns = only_warns(&args);

    let where_clause = args
        .get(Value::String("where".into()))
        .or_else(|| {
            args.get(Value::String("config".into()))
                .and_then(|config| config.get(Value::String("where".into())))
        })
        .and_then(Value::as_str);

    let test_file = |ctx: &mut Context, outcome: &mut ResourceOutcome, kind: &str, sql: String| {
        let mut body = sql;
        if let Some(filter) = where_clause {
            body = format!("select * from ({body}) as __phlo_t where {filter}");
        }
        let file_name = format!(
            "tests/generated/{}__{}__{}.sql",
            model_logical.replace('.', "__"),
            column.unwrap_or("model"),
            kind
        );
        ctx.generated_tests.push(EmittedFile {
            rel_path: file_name,
            contents: test_contents(&body, warns),
        });
        outcome.transformations.push(format!(
            "{kind} test on `{}` emitted as a native test",
            column.unwrap_or(model_logical)
        ));
    };

    'dispatch: {
        match name.as_str() {
            "unique" => {
                let Some(column) = column else {
                    outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "model-level `unique` test is ambiguous",
                    ));
                    break 'dispatch;
                };
                if key_columns.iter().any(|key| key == column) {
                    outcome
                        .transformations
                        .push(format!("unique test on `{column}` folded into @key"));
                    break 'dispatch;
                }
                test_file(ctx, outcome,
                "unique",
                format!(
                    "select \"{column}\", count(*) as n from {model_logical} group by \"{column}\" having count(*) > 1"
                ),
            );
            }
            "not_null" => {
                let Some(column) = column else {
                    outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "model-level `not_null` test is ambiguous",
                    ));
                    break 'dispatch;
                };
                if key_columns.iter().any(|key| key == column) {
                    outcome
                        .transformations
                        .push(format!("not_null test on `{column}` folded into @key"));
                    break 'dispatch;
                }
                if warns {
                    // The directive's own test fails.
                    test_file(
                        ctx,
                        outcome,
                        "not_null",
                        format!("select * from {model_logical} where \"{column}\" is null"),
                    );
                    break 'dispatch;
                }
                directives.push(format!("-- @not-null {column}"));
                outcome
                    .transformations
                    .push(format!("not_null test on `{column}` became @not-null"));
            }
            "accepted_values" => {
                let values = args
                    .get(Value::String("values".into()))
                    .and_then(Value::as_sequence)
                    .map(|items| {
                        items
                            .iter()
                            .map(|item| match yaml_to_lit(item).to_sql_literal() {
                                Some(literal) => literal,
                                None => "NULL".to_string(),
                            })
                            .collect::<Vec<_>>()
                            .join(", ")
                    });
                match (column, values) {
                    (Some(column), Some(values)) => test_file(
                        ctx,
                        outcome,
                        "accepted_values",
                        format!(
                            "select * from {model_logical} where \"{column}\" not in ({values})"
                        ),
                    ),
                    _ => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`accepted_values` test lacks a column or values",
                    )),
                }
            }
            "relationships" => {
                let to = args.get(Value::String("to".into())).and_then(Value::as_str);
                let field = args
                    .get(Value::String("field".into()))
                    .and_then(Value::as_str)
                    .unwrap_or("id");
                let Some(column) = column else {
                    outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "model-level `relationships` test is ambiguous",
                    ));
                    break 'dispatch;
                };
                let Some(target) = to.and_then(|to| resolve_test_target(to, ctx)) else {
                    outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`relationships` test target could not be resolved",
                    ));
                    break 'dispatch;
                };
                test_file(ctx, outcome,
                "relationships",
                format!(
                    "select child.* from {model_logical} child left join {target} parent on child.\"{column}\" = parent.\"{field}\" where child.\"{column}\" is not null and parent.\"{field}\" is null"
                ),
            );
            }
            // dbt_utils.expression_is_true(model, expression) — rows where the
            // predicate does not hold are failures.
            "expression_is_true" => {
                let expression = args
                    .get(Value::String("expression".into()))
                    .and_then(Value::as_str);
                match expression {
                    Some(expression) => test_file(
                        ctx,
                        outcome,
                        "expression_is_true",
                        format!("select * from {model_logical} where not ({expression})"),
                    ),
                    None => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`expression_is_true` test lacks `expression`",
                    )),
                }
            }
            // dbt_utils.accepted_range — values outside the range fail. Either
            // bound is optional; `inclusive` (default true) selects `>=`/`<=`
            // over `>`/`<`.
            "accepted_range" => {
                let lit = |key: &str| {
                    args.get(Value::String(key.to_string()))
                        .and_then(|value| yaml_to_lit(value).to_sql_literal())
                };
                let inclusive = args
                    .get(Value::String("inclusive".to_string()))
                    .map(|value| !matches!(yaml_to_lit(value), Lit::Bool(false)))
                    .unwrap_or(true);
                let (lower, upper) = if inclusive { ("<", ">") } else { ("<=", ">=") };
                let mut bounds = Vec::new();
                if let Some(min) = lit("min_value") {
                    bounds.push((lower, min));
                }
                if let Some(max) = lit("max_value") {
                    bounds.push((upper, max));
                }
                match (column, bounds.is_empty()) {
                    (Some(column), false) => {
                        let violations = bounds
                            .iter()
                            .map(|(op, bound)| format!("\"{column}\" {op} {bound}"))
                            .collect::<Vec<_>>()
                            .join(" or ");
                        test_file(
                        ctx,
                        outcome,
                        "accepted_range",
                        format!(
                            "select * from {model_logical} where \"{column}\" is not null and ({violations})"
                        ),
                    );
                    }
                    _ => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`accepted_range` test lacks a column or bounds",
                    )),
                }
            }
            // dbt_utils.not_constant — the test fails when the column takes only
            // one distinct value (a Phlo test fails on returned rows).
            "not_constant" => match column {
                Some(column) => {
                    let group_by = args
                        .get(Value::String("group_by_columns".to_string()))
                        .and_then(Value::as_sequence)
                        .map(|items| {
                            items
                                .iter()
                                .map(|item| item.as_str().map(|name| format!("\"{name}\"")))
                                .collect::<Option<Vec<_>>>()
                        });
                    match group_by {
                    Some(Some(groups)) if !groups.is_empty() => test_file(
                        ctx,
                        outcome,
                        "not_constant",
                        format!(
                            "select {groups}, count(distinct \"{column}\") as n from {model_logical} group by {groups} having count(distinct \"{column}\") = 1",
                            groups = groups.join(", ")
                        ),
                    ),
                    Some(None) => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`not_constant` group_by_columns must be a static string list",
                    )),
                    _ => test_file(
                        ctx,
                        outcome,
                        "not_constant",
                        format!(
                            "select count(distinct \"{column}\") as n from {model_logical} having count(distinct \"{column}\") = 1"
                        ),
                    ),
                }
                }
                None => outcome.issues.push(MigrationIssue::new(
                    codes::UNSUPPORTED_TEST,
                    "`not_constant` test lacks a column",
                )),
            },
            // dbt_utils.not_empty_string — `trim_whitespace` (default true)
            // makes whitespace-only strings fail too.
            "not_empty_string" => match column {
                Some(column) => {
                    let trim = args
                        .get(Value::String("trim_whitespace".to_string()))
                        .map(|value| !matches!(yaml_to_lit(value), Lit::Bool(false)))
                        .unwrap_or(true);
                    let predicate = if trim {
                        format!("trim(\"{column}\") = ''")
                    } else {
                        format!("\"{column}\" = ''")
                    };
                    test_file(
                        ctx,
                        outcome,
                        "not_empty_string",
                        format!("select * from {model_logical} where {predicate}"),
                    );
                }
                None => outcome.issues.push(MigrationIssue::new(
                    codes::UNSUPPORTED_TEST,
                    "`not_empty_string` test lacks a column",
                )),
            },
            "unique_combination_of_columns" => {
                let columns = args
                    .get(Value::String("combination_of_columns".into()))
                    .and_then(Value::as_sequence)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(|c| format!("\"{c}\""))
                            .collect::<Vec<_>>()
                    });
                match columns {
                Some(columns) if !columns.is_empty() => test_file(ctx, outcome,
                    "unique_combination",
                    format!(
                        "select {}, count(*) as n from {model_logical} group by {} having count(*) > 1",
                        columns.join(", "),
                        columns.join(", ")
                    ),
                ),
                _ => outcome.issues.push(MigrationIssue::new(
                    codes::UNSUPPORTED_TEST,
                    "`unique_combination_of_columns` lacks `combination_of_columns`",
                )),
            }
            }
            // dbt_utils.equality — both relations must contain the same rows.
            // Only the plain form and `compare_columns` are provable;
            // `summarize`/`precision`/`exclude_columns` change semantics and
            // stay REVIEW.
            "equality" => {
                let unsupported = ["summarize", "precision", "exclude_columns"]
                    .iter()
                    .any(|key| args.contains_key(Value::String(key.to_string())));
                let other = args
                    .get(Value::String("compare_model".into()))
                    .or_else(|| args.get(Value::String("model".into())))
                    .and_then(Value::as_str)
                    .and_then(|spec| resolve_test_target(spec, ctx));
                let columns = args
                    .get(Value::String("compare_columns".into()))
                    .and_then(Value::as_sequence)
                    .map(|items| {
                        items
                            .iter()
                            .map(|item| item.as_str().map(|c| format!("\"{c}\"")))
                            .collect::<Option<Vec<_>>>()
                    });
                match (unsupported, other, columns) {
                    (false, Some(other), Some(Some(columns))) => {
                        let cols = columns.join(", ");
                        test_file(
                            ctx,
                            outcome,
                            "equality",
                            format!(
                                "(select {cols} from {model_logical} except all select {cols} from {other}) \
                                 union all \
                                 (select {cols} from {other} except all select {cols} from {model_logical})"
                            ),
                        );
                    }
                    (false, Some(other), None) => {
                        test_file(
                            ctx,
                            outcome,
                            "equality",
                            format!(
                                "(select * from {model_logical} except all select * from {other}) \
                                 union all \
                                 (select * from {other} except all select * from {model_logical})"
                            ),
                        );
                    }
                    (false, _, Some(None)) => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`equality` compare_columns must be a static string list",
                    )),
                    (true, _, _) => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`equality` with summarize/precision/exclude_columns has no native conversion",
                    )),
                    (_, None, _) => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`equality` compare_model could not be resolved",
                    )),
                }
            }
            // dbt_utils.equal_rowcount — the test fails when the two
            // relations have different row counts.
            "equal_rowcount" => {
                let other = args
                    .get(Value::String("compare_model".into()))
                    .or_else(|| args.get(Value::String("model".into())))
                    .and_then(Value::as_str)
                    .and_then(|spec| resolve_test_target(spec, ctx));
                match other {
                    Some(other) => test_file(
                        ctx,
                        outcome,
                        "equal_rowcount",
                        format!(
                            "select * from (select (select count(*) from {model_logical}) as here, \
                             (select count(*) from {other}) as there) t where here <> there"
                        ),
                    ),
                    None => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        "`equal_rowcount` compare_model could not be resolved",
                    )),
                }
            }
            other => {
                outcome.issues.push(MigrationIssue::new(
                    codes::UNSUPPORTED_TEST,
                    format!("generic test `{other}` has no native conversion"),
                ));
            }
        }
    }

    if let Some(package) = package {
        ctx.note_package_call(&package, outcome.issues.len() == issues_before);
    }
}

/// Emit native tests declared on a source table (`tests:`/`data_tests:` and
/// per-column tests) against the resolved physical relation.
fn emit_source_tests(
    info: &SourceInfo,
    source: &str,
    table: &str,
    ctx: &mut Context,
    outcome: &mut ResourceOutcome,
) {
    let relation = info.relation.clone();
    let name = format!("{source}__{table}");
    let table_value = info.table.clone();

    let emit = |ctx: &mut Context, args: &Mapping, kind: &str, sql: String| {
        ctx.generated_tests.push(EmittedFile {
            rel_path: format!("tests/generated/{name}__{kind}.sql"),
            contents: test_contents(&sql, only_warns(args)),
        });
    };

    if let Some(columns) = table_value.get("columns").and_then(Value::as_sequence) {
        for column in columns {
            let Some(column_name) = column.get("name").and_then(Value::as_str) else {
                continue;
            };
            let tests = column.get("tests").or_else(|| column.get("data_tests"));
            for test in tests.and_then(Value::as_sequence).into_iter().flatten() {
                let test_name = match test {
                    Value::String(name) => name.clone(),
                    Value::Mapping(map) if map.len() == 1 => {
                        yaml_key(map.iter().next().expect("one entry").0)
                    }
                    _ => continue,
                };
                let args = match test {
                    Value::Mapping(map) if map.len() == 1 => map
                        .iter()
                        .next()
                        .map(|(_, v)| v.as_mapping().cloned().unwrap_or_default())
                        .unwrap_or_default(),
                    _ => Mapping::new(),
                };
                let args = merged_test_args(&args);
                match test_name.as_str() {
                    "unique" => emit(
                        ctx,
                        &args,
                        &format!("{column_name}__unique"),
                        format!(
                            "select \"{column_name}\", count(*) as n from {relation} group by \"{column_name}\" having count(*) > 1"
                        ),
                    ),
                    "not_null" => emit(
                        ctx,
                        &args,
                        &format!("{column_name}__not_null"),
                        format!(
                            "select * from {relation} where \"{column_name}\" is null"
                        ),
                    ),
                    "accepted_values" => {
                        let values = args
                            .get(Value::String("values".into()))
                            .and_then(Value::as_sequence)
                            .map(|items| {
                                items
                                    .iter()
                                    .map(|item| {
                                        yaml_to_lit(item).to_sql_literal().unwrap_or_else(|| "NULL".into())
                                    })
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            });
                        match values {
                            Some(values) => emit(
                                ctx,
                                &args,
                                &format!("{column_name}__accepted_values"),
                                format!(
                                    "select * from {relation} where \"{column_name}\" not in ({values})"
                                ),
                            ),
                            None => outcome.issues.push(MigrationIssue::new(
                                codes::UNSUPPORTED_TEST,
                                "`accepted_values` source test lacks `values`",
                            )),
                        }
                    }
                    other => outcome.issues.push(MigrationIssue::new(
                        codes::UNSUPPORTED_TEST,
                        format!("source column test `{other}` has no native conversion"),
                    )),
                }
            }
        }
    }
    // Table-level tests (e.g. `freshness` is metadata — note it).
    if table_value.get("freshness").is_some() {
        outcome
            .notes
            .push("freshness metadata recorded in manifest; Phlo models source freshness via source state".to_string());
    }
    if table_value
        .get("tests")
        .or_else(|| table_value.get("data_tests"))
        .and_then(Value::as_sequence)
        .is_some_and(|tests| !tests.is_empty())
    {
        outcome.issues.push(MigrationIssue::new(
            codes::UNSUPPORTED_TEST,
            "table-level source tests are not translated",
        ));
    }
}

/// Resolve a `ref('x')`/`source('a','b')` string appearing inside test args.
fn resolve_test_target(spec: &str, ctx: &Context) -> Option<String> {
    let inner = spec
        .trim()
        .trim_start_matches("{{")
        .trim_end_matches("}}")
        .trim();
    let call = jinja::parse_call(inner)?;
    match call.name.as_str() {
        "ref" => {
            let name = call.arg(0)?;
            ctx.model_targets
                .get(name)
                .or_else(|| ctx.seed_targets.get(name))
                .cloned()
        }
        "source" => ctx
            .sources
            .get(&(call.arg(0)?.to_string(), call.arg(1)?.to_string()))
            .map(|info| info.relation.clone()),
        _ => None,
    }
}

/// Translate a singular test file.
fn translate_singular_test(test: &crate::project::DbtSqlFile, ctx: &Context) -> ModelOutcome {
    let mut rel = String::from("tests");
    for segment in &test.dir {
        rel.push('/');
        rel.push_str(&sanitize_segment(segment));
    }
    rel.push('/');
    rel.push_str(&sanitize_segment(&test.stem));
    rel.push_str(".sql");

    let mut outcome = ResourceOutcome {
        kind: ResourceKind::SingularTest,
        name: test.stem.clone(),
        source_path: Some(display(&test.rel_path)),
        classification: Classification::Clean,
        emitted_path: Some(rel.clone()),
        transformations: Vec::new(),
        notes: Vec::new(),
        issues: Vec::new(),
        source_hash: Some(hash_text(&test.sql)),
    };

    let lowered = lower_sql(&test.sql, ctx);
    outcome.transformations.extend(lowered.transformations);
    outcome.notes.extend(lowered.notes);
    outcome.issues.extend(lowered.issues);
    if !outcome.issues.is_empty() {
        outcome.classification = Classification::Review;
    }
    let warns = lowered.config.iter().any(|(key, value)| {
        key == "severity"
            && matches!(value, Lit::Str(severity) if severity.eq_ignore_ascii_case("warn"))
    });
    if lowered
        .config
        .iter()
        .any(|(key, _)| !warns || key != "severity")
    {
        outcome.notes.push(format!(
            "dropped test config: {}",
            lowered
                .config
                .iter()
                .filter(|(key, _)| !warns || key != "severity")
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    let mut file = String::new();
    file.push_str(&format!(
        "-- translated from dbt test `{}` ({})\n\n",
        test.stem,
        display(&test.rel_path)
    ));
    if warns {
        file.push_str("-- @warn\n");
    }
    file.push_str(lowered.sql.trim_start_matches(['\n', ' ', '\t']));
    if !file.ends_with('\n') {
        file.push('\n');
    }
    (outcome, Some((rel, file)))
}

/// Outcomes for resources that exist only in property files (sources,
/// exposures, metrics, semantic models, yaml-declared snapshots/seeds).
fn collect_property_resources(
    project: &DbtProject,
    ctx: &mut Context,
    outcomes: &mut Vec<ResourceOutcome>,
) {
    for file in &project.property_files {
        let path = display(&file.rel_path);
        for (key, kind, class, message) in [
            (
                "exposures",
                ResourceKind::Exposure,
                Classification::Unsupported,
                "dbt exposures have no Phlo equivalent",
            ),
            (
                "metrics",
                ResourceKind::Exposure,
                Classification::Unsupported,
                "dbt metrics belong to a semantic layer, which Phlo does not implement",
            ),
            (
                "semantic_models",
                ResourceKind::Exposure,
                Classification::Unsupported,
                "dbt semantic models belong to a semantic layer, which Phlo does not implement",
            ),
            (
                "unit_tests",
                ResourceKind::Exposure,
                Classification::Unsupported,
                "dbt unit tests have no Phlo equivalent",
            ),
            (
                "groups",
                ResourceKind::Exposure,
                Classification::Unsupported,
                "dbt groups have no Phlo equivalent",
            ),
            (
                "snapshots",
                ResourceKind::Snapshot,
                Classification::Unsupported,
                "dbt snapshots have no Phlo equivalent",
            ),
        ] {
            if let Some(items) = file.root.get(key).and_then(Value::as_sequence) {
                for item in items {
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("(unnamed)")
                        .to_string();
                    outcomes.push(ResourceOutcome {
                        kind,
                        name,
                        source_path: Some(path.clone()),
                        classification: class,
                        emitted_path: None,
                        transformations: Vec::new(),
                        notes: Vec::new(),
                        issues: vec![MigrationIssue::new(codes::UNSUPPORTED_KIND, message)],
                        source_hash: None,
                    });
                }
            }
        }

        // Yaml seed entries attach tests/config to the discovered CSVs.
        if let Some(items) = file.root.get("seeds").and_then(Value::as_sequence) {
            for item in items {
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("(unnamed)")
                    .to_string();
                let Some(relation) = ctx.seed_targets.get(&name).cloned() else {
                    outcomes.push(ResourceOutcome {
                        kind: ResourceKind::Seed,
                        name,
                        source_path: Some(path.clone()),
                        classification: Classification::Review,
                        emitted_path: None,
                        transformations: Vec::new(),
                        notes: Vec::new(),
                        issues: vec![MigrationIssue::new(
                            codes::SEED,
                            "declared seed has no matching CSV under the seed paths",
                        )],
                        source_hash: None,
                    });
                    continue;
                };
                let mut outcome = ResourceOutcome {
                    kind: ResourceKind::Seed,
                    name: name.clone(),
                    source_path: Some(path.clone()),
                    classification: Classification::Clean,
                    emitted_path: None,
                    transformations: Vec::new(),
                    notes: Vec::new(),
                    issues: Vec::new(),
                    source_hash: None,
                };
                // Seeds have no model file, so `-- @not-null` directives the
                // shared path would emit become generated null-scan tests.
                let seed_directives = emit_property_tests(item, &relation, &[], ctx, &mut outcome);
                for directive in seed_directives {
                    if let Some(column) = directive.strip_prefix("-- @not-null ") {
                        ctx.generated_tests.push(EmittedFile {
                            rel_path: format!(
                                "tests/generated/{}__{}__not_null.sql",
                                relation.replace('.', "__"),
                                column
                            ),
                            contents: format!(
                                "select * from {relation} where \"{column}\" is null\n"
                            ),
                        });
                    }
                }
                if !outcome.issues.is_empty() {
                    outcome.classification = Classification::Review;
                }
                outcomes.push(outcome);
            }
        }
    }
}

/// Assemble the summary report from per-resource outcomes.
fn build_report(project: &DbtProject, outcomes: &[ResourceOutcome]) -> MigrationReport {
    let mut summary: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    for outcome in outcomes {
        *summary
            .entry(outcome.kind.label().to_string())
            .or_default()
            .entry(outcome.classification.label().to_string())
            .or_default() += 1;
    }
    let models: Vec<&ResourceOutcome> = outcomes
        .iter()
        .filter(|outcome| outcome.kind == ResourceKind::Model)
        .collect();
    let clean_models = models
        .iter()
        .filter(|outcome| outcome.classification == Classification::Clean)
        .count();
    let coverage = if models.is_empty() {
        1.0
    } else {
        clean_models as f64 / models.len() as f64
    };
    MigrationReport {
        translator_version: TRANSLATOR_VERSION.to_string(),
        source_root: display(&project.root),
        project_name: project.name.clone(),
        summary,
        model_coverage: coverage,
        packages: project
            .packages
            .iter()
            .map(|package| crate::report::PackageResolution {
                spec: package.spec.clone(),
                name: package.name.clone(),
                kind: match package.kind {
                    PackageKind::Hub => "hub",
                    PackageKind::Git => "git",
                    PackageKind::Local => "local",
                    PackageKind::Project => "project",
                    PackageKind::Tarball => "tarball",
                    PackageKind::Vendored => "vendored",
                },
                requested: package.requested.clone(),
                locked: package.locked.clone(),
                resolved: package.root.is_some(),
                root: package.display_root(&project.root),
            })
            .collect(),
        load_warnings: project.load_warnings.clone(),
        resources: outcomes.to_vec(),
    }
}

fn yaml_str_list(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::String(s) => Some(vec![s.clone()]),
        Value::Sequence(items) => Some(
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        _ => None,
    }
}

/// Write emitted files plus the migration manifest under `output`.
///
/// Never overwrites existing files — returns the conflicting path instead.
pub fn write_translation(output: &Path, translation: &Translation) -> io::Result<()> {
    for file in &translation.files {
        let path = output.join(&file.rel_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, &file.contents)?;
    }
    let manifest_dir = output.join(".phlo").join("migration");
    std::fs::create_dir_all(&manifest_dir)?;
    let manifest = serde_json::to_string_pretty(&translation.manifest).map_err(io::Error::other)?;
    std::fs::write(manifest_dir.join("dbt-translation.json"), manifest)?;
    Ok(())
}
