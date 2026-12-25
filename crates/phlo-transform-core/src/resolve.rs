//! Deterministic relation resolution.
//!
//! Resolution never guesses. If more than one model matches at a given
//! precedence level the result is [`Resolution::Ambiguous`], which the
//! compiler turns into an error listing every candidate.

use std::collections::HashMap;

use phlo_transform_sql::RelationName;

use crate::identity::{ModelId, Namespace, SourceId};
use crate::model::{Relation, RootRef, TransformRootId};

/// A model known to the resolver, before its own dependencies are resolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryEntry {
    pub id: ModelId,
    pub namespace: Namespace,
    pub path: Vec<String>,
    pub root: Option<RootRef>,
}

/// The outcome of resolving a relation name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// Resolves to a workspace model.
    Model(ModelId),
    /// Not produced by the workspace, so treated as an external source.
    External(SourceId),
    /// More than one model matched; this is a compilation error.
    Ambiguous(Vec<ModelId>),
}

/// Resolves relations against a fixed set of models.
///
/// Resolution runs once per relation reference in every model, so the
/// precedence levels are indexed rather than scanned — a linear scan here is
/// O(models²) on large workspaces.
///
/// SQL does not tell `Raw.Orders` from `raw.orders`, so a name that fits no
/// model as written is looked up again without its case.
#[derive(Clone, Debug, Default)]
pub struct Resolver {
    as_written: Index,
    folded: Index,
}

#[derive(Clone, Debug, Default)]
struct Index {
    by_logical: HashMap<String, Vec<ModelId>>,
    by_namespace: HashMap<(Namespace, String), Vec<ModelId>>,
    by_root: HashMap<(TransformRootId, String), Vec<ModelId>>,
    /// Every dotted suffix of each logical name → the models carrying it.
    by_suffix: HashMap<String, Vec<ModelId>>,
}

impl Resolver {
    pub fn new(entries: Vec<RegistryEntry>) -> Self {
        let mut resolver = Self::default();
        for entry in entries {
            resolver.as_written.insert(&entry, str::to_string);
            resolver.folded.insert(&entry, str::to_ascii_lowercase);
        }
        resolver
    }

    /// Resolve `name` in the context of `current`.
    ///
    /// Precedence:
    /// 1. exact fully-qualified workspace model;
    /// 2. current namespace;
    /// 3. current transform root;
    /// 4. globally unique workspace model (suffix match);
    /// 5. external source.
    pub fn resolve(&self, current: &RegistryEntry, name: &RelationName) -> Resolution {
        self.lookup(Some(current), name)
    }

    /// Resolve `name` without model-local context (used by tests).
    pub fn resolve_global(&self, name: &RelationName) -> Resolution {
        self.lookup(None, name)
    }

    fn lookup(&self, current: Option<&RegistryEntry>, name: &RelationName) -> Resolution {
        let full = name.as_dotted();
        self.as_written
            .lookup(current, &full, str::to_string)
            .or_else(|| {
                self.folded
                    .lookup(current, &full.to_ascii_lowercase(), str::to_ascii_lowercase)
            })
            .unwrap_or_else(|| {
                // Any relation not produced by the workspace is an external source
                // candidate. Live catalogue introspection is out of scope for Phase 1.
                let parts = name.parts().to_vec();
                Resolution::External(SourceId::new(parts).expect("relation names are non-empty"))
            })
    }
}

impl Index {
    fn insert(&mut self, entry: &RegistryEntry, key: impl Fn(&str) -> String) {
        let logical = key(&entry.id.logical_name());
        self.by_logical
            .entry(logical.clone())
            .or_default()
            .push(entry.id.clone());
        self.by_namespace
            .entry((
                Namespace::new(key(entry.namespace.as_str())),
                key(&entry.id.local_name()),
            ))
            .or_default()
            .push(entry.id.clone());
        if let Some(root) = &entry.root {
            self.by_root
                .entry((root.id, key(&root.relative_path.join("."))))
                .or_default()
                .push(entry.id.clone());
        }
        // `logical == name` and `logical.ends_with(".{name}")` both mean
        // `name` is a dotted suffix of the logical name.
        self.by_suffix
            .entry(logical.clone())
            .or_default()
            .push(entry.id.clone());
        for (position, _) in logical.match_indices('.') {
            self.by_suffix
                .entry(logical[position + 1..].to_string())
                .or_default()
                .push(entry.id.clone());
        }
    }

    fn lookup(
        &self,
        current: Option<&RegistryEntry>,
        full: &str,
        key: impl Fn(&str) -> String,
    ) -> Option<Resolution> {
        let found =
            |candidates: Option<&Vec<ModelId>>| unique(candidates.cloned().unwrap_or_default());
        found(self.by_logical.get(full))
            .or_else(|| {
                let namespace = Namespace::new(key(current?.namespace.as_str()));
                found(self.by_namespace.get(&(namespace, full.to_string())))
            })
            .or_else(|| {
                let root = current?.root.as_ref()?.id;
                found(self.by_root.get(&(root, full.to_string())))
            })
            .or_else(|| found(self.by_suffix.get(full)))
    }
}

/// Turn a candidate set into a resolution. Zero candidates means "no
/// match at this level" (continue); one means success; more than one is
/// an ambiguity that must fail.
fn unique(mut candidates: Vec<ModelId>) -> Option<Resolution> {
    candidates.sort();
    candidates.dedup();
    match candidates.len() {
        0 => None,
        1 => Some(Resolution::Model(candidates.pop().expect("one candidate"))),
        _ => Some(Resolution::Ambiguous(candidates)),
    }
}

/// Build the physical relation for a logical source.
///
/// Sources named with one or two parts take the workspace defaults; a
/// three-or-more-part name is already catalog-qualified and kept verbatim.
pub fn relation_for_source(
    source: &SourceId,
    default_catalog: Option<&str>,
    default_schema: Option<&str>,
) -> Relation {
    let parts = source.parts();
    let schema = || default_schema.unwrap_or("default").to_string();
    let catalog = || default_catalog.map(str::to_string);
    match parts.len() {
        0 => Relation {
            catalog: catalog(),
            schema: schema(),
            table: String::new(),
        },
        1 => Relation {
            catalog: catalog(),
            schema: schema(),
            table: parts[0].clone(),
        },
        2 => Relation {
            catalog: catalog(),
            schema: parts[0].clone(),
            table: parts[1].clone(),
        },
        _ => Relation {
            catalog: Some(parts[0].clone()),
            schema: parts[1].clone(),
            table: parts[2..].join("."),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: &str) -> RegistryEntry {
        let id = ModelId::parse(name).unwrap();
        RegistryEntry {
            namespace: id.namespace().clone(),
            path: id.path().to_vec(),
            id,
            root: None,
        }
    }

    fn resolver(names: &[&str]) -> Resolver {
        Resolver::new(names.iter().map(|name| entry(name)).collect())
    }

    fn relation(name: &str) -> RelationName {
        RelationName::new(name.split('.').map(str::to_string).collect()).unwrap()
    }

    #[test]
    fn resolves_exact_qualified_name() {
        let resolver = resolver(&["assay.raw", "reporting.monthly"]);
        let current = entry("reporting.monthly");
        assert_eq!(
            resolver.resolve(&current, &relation("assay.raw")),
            Resolution::Model(ModelId::parse("assay.raw").unwrap())
        );
    }

    #[test]
    fn resolves_in_current_namespace() {
        let resolver = resolver(&["assay.raw", "assay.results"]);
        let current = entry("assay.results");
        assert_eq!(
            resolver.resolve(&current, &relation("raw")),
            Resolution::Model(ModelId::parse("assay.raw").unwrap())
        );
    }

    #[test]
    fn resolves_globally_unique_suffix() {
        let resolver = resolver(&["assay.raw", "shared.samples"]);
        let current = entry("reporting.monthly");
        assert_eq!(
            resolver.resolve(&current, &relation("samples")),
            Resolution::Model(ModelId::parse("shared.samples").unwrap())
        );
    }

    #[test]
    fn ambiguous_suffix_is_an_error() {
        let resolver = resolver(&["assay.results", "manufacturing.results"]);
        let current = entry("reporting.monthly");
        match resolver.resolve(&current, &relation("results")) {
            Resolution::Ambiguous(mut candidates) => {
                candidates.sort();
                assert_eq!(candidates.len(), 2);
            }
            other => panic!("expected ambiguity, got {other:?}"),
        }
    }

    #[test]
    fn a_name_in_another_case_is_the_same_model() {
        let resolver = resolver(&["assay.raw", "assay.results"]);
        let current = entry("assay.results");
        for written in ["ASSAY.RAW", "Assay.raw", "Raw"] {
            assert_eq!(
                resolver.resolve(&current, &relation(written)),
                Resolution::Model(ModelId::parse("assay.raw").unwrap()),
                "{written}"
            );
        }
    }

    #[test]
    fn unknown_name_becomes_external() {
        let resolver = resolver(&["assay.raw"]);
        let current = entry("assay.raw");
        assert_eq!(
            resolver.resolve(&current, &relation("lims.samples")),
            Resolution::External(SourceId::new(vec!["lims".into(), "samples".into()]).unwrap())
        );
    }
}
