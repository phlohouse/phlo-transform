//! Model SQL compilation: rewrite workspace relations to their physical
//! targets.
//!
//! Native SQL refers to models by logical name (`assay.raw`). Before
//! execution the compiler replaces every relation that resolves to a workspace
//! model with that model's physical target relation.
//!
//! External sources are left untouched unless a default catalog is
//! configured: a source named `schema.table` would otherwise resolve through
//! the session catalog, which under a candidate environment is the wrong
//! branch — or no catalog at all. When `default_catalog` is set, sources with
//! fewer than three name parts are rewritten to the same physical relation
//! [`relation_for_source`] maps them to, so compiled SQL names the relation
//! the engine actually loads seeds into and probes.
//!
//! The rewrite mirrors relation extraction exactly, including CTE scope, so a
//! CTE that shadows a workspace model name is never rewritten.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use phlo_transform_sql::RelationName;
use sqlparser::ast::Statement;
use sqlparser::ast::{
    Ident, ObjectName, ObjectNamePart, Query, TableAlias, TableFactor, VisitMut, VisitorMut,
};

use crate::identity::ModelId;
use crate::model::Relation;
use crate::resolve::{relation_for_source, RegistryEntry, Resolution, Resolver};

/// Rewrite a model's statements into compiled SQL.
///
/// When `current` is `None` the rewrite uses global resolution (used for
/// tests, which have no namespace context). `ephemerals` maps ephemeral model
/// ids to their already-expanded queries; references to them are inlined as
/// derived tables rather than rewritten to a physical target.
pub(crate) fn rewrite_statements(
    statements: &mut [Statement],
    current: Option<&RegistryEntry>,
    resolver: &Resolver,
    targets: &BTreeMap<ModelId, Relation>,
    ephemerals: &BTreeMap<ModelId, Query>,
    default_catalog: Option<&str>,
    default_schema: Option<&str>,
) -> String {
    for statement in statements.iter_mut() {
        let mut rewriter = RelationRewriter {
            cte_scopes: Vec::new(),
            current,
            resolver,
            targets,
            ephemerals,
            default_catalog,
            default_schema,
        };
        let _ = statement.visit(&mut rewriter);
    }

    statements
        .iter()
        .map(|statement| statement.to_string())
        .collect::<Vec<_>>()
        .join(";\n")
}

struct RelationRewriter<'a> {
    cte_scopes: Vec<Vec<String>>,
    current: Option<&'a RegistryEntry>,
    resolver: &'a Resolver,
    targets: &'a BTreeMap<ModelId, Relation>,
    ephemerals: &'a BTreeMap<ModelId, Query>,
    default_catalog: Option<&'a str>,
    default_schema: Option<&'a str>,
}

impl RelationRewriter<'_> {
    fn is_cte(&self, name: &RelationName) -> bool {
        if !name.is_simple() {
            return false;
        }
        let needle = name.last();
        self.cte_scopes
            .iter()
            .rev()
            .any(|scope| scope.iter().any(|candidate| candidate == needle))
    }
}

impl VisitorMut for RelationRewriter<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let names = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| cte.alias.name.value.clone())
                    .collect()
            })
            .unwrap_or_default();
        self.cte_scopes.push(names);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.cte_scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        let TableFactor::Table {
            name,
            args,
            alias: existing_alias,
            ..
        } = factor
        else {
            return ControlFlow::Continue(());
        };
        if args.is_some() {
            return ControlFlow::Continue(());
        }
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
            .collect();
        let Some(relation) = RelationName::new(parts) else {
            return ControlFlow::Continue(());
        };
        if self.is_cte(&relation) {
            return ControlFlow::Continue(());
        }
        let resolution = match self.current {
            Some(current) => self.resolver.resolve(current, &relation),
            None => self.resolver.resolve_global(&relation),
        };
        let id = match resolution {
            Resolution::Model(id) => id,
            Resolution::External(source) => {
                // Only a configured catalog changes a source reference: a
                // one/two-part name would otherwise resolve through the
                // session catalog instead of the workspace's.
                if self.default_catalog.is_some() && source.parts().len() < 3 {
                    *name = source_name(&relation_for_source(
                        &source,
                        self.default_catalog,
                        self.default_schema,
                    ));
                }
                return ControlFlow::Continue(());
            }
            Resolution::Ambiguous(_) => return ControlFlow::Continue(()),
        };
        if let Some(subquery) = self.ephemerals.get(&id) {
            // Keep the user's alias (`from x as y`) — outer column refs bind
            // to it; otherwise name the derived table after the model.
            let alias = existing_alias.take().or(Some(TableAlias {
                explicit: true,
                name: Ident::new(relation.last()),
                columns: Vec::new(),
                at: None,
            }));
            *factor = TableFactor::Derived {
                lateral: false,
                subquery: Box::new(subquery.clone()),
                alias,
                sample: None,
            };
        } else if let Some(target) = self.targets.get(&id) {
            *name = target_name(target);
        }
        ControlFlow::Continue(())
    }
}

/// A model's physical target, every part quoted exactly as the adapters
/// quote it when they create the relation (`Relation::sql`). Bare names would
/// break on a reserved word (DuckDB rejects `default.stg_events`) and, on
/// case-folding dialects such as Snowflake, name a different relation from
/// the one the engine created.
fn target_name(relation: &Relation) -> ObjectName {
    object_name(relation, |value| Ident::with_quote('"', value))
}

/// A rewritten source reference: bare where SQL allows it, so a user's source
/// keeps the case rules of the dialect it was written for.
fn source_name(relation: &Relation) -> ObjectName {
    object_name(relation, identifier)
}

fn object_name(relation: &Relation, part: impl Fn(&str) -> Ident) -> ObjectName {
    let mut parts = Vec::with_capacity(3);
    if let Some(catalog) = &relation.catalog {
        parts.push(ObjectNamePart::Identifier(part(catalog)));
    }
    parts.push(ObjectNamePart::Identifier(part(&relation.schema)));
    parts.push(ObjectNamePart::Identifier(part(&relation.table)));
    ObjectName(parts)
}

/// A name part as SQL writes it: bare when it is a plain identifier, quoted
/// otherwise. A run's catalogue can be named after its branch
/// (`iceberg_pipeline-run-…`), which unquoted is not valid SQL, and a name
/// that is a reserved word in any supported dialect (`default`, `order`) is
/// not an identifier unquoted.
fn identifier(value: &str) -> Ident {
    let mut chars = value.chars();
    let plain = chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain && !is_reserved(value) {
        Ident::new(value)
    } else {
        Ident::with_quote('"', value)
    }
}

/// Words reserved by at least one supported adapter dialect (DuckDB, Trino,
/// Snowflake): the union, so one compiled form is valid on all of them.
/// Sorted, for binary search.
const RESERVED: &[&str] = &[
    "ACCOUNT",
    "ALL",
    "ALTER",
    "ANALYSE",
    "ANALYZE",
    "AND",
    "ANY",
    "ARRAY",
    "AS",
    "ASC",
    "ASYMMETRIC",
    "BETWEEN",
    "BOTH",
    "BY",
    "CASE",
    "CAST",
    "CHECK",
    "COLLATE",
    "COLUMN",
    "CONNECT",
    "CONNECTION",
    "CONSTRAINT",
    "CREATE",
    "CROSS",
    "CUBE",
    "CURRENT",
    "CURRENT_CATALOG",
    "CURRENT_DATE",
    "CURRENT_PATH",
    "CURRENT_ROLE",
    "CURRENT_SCHEMA",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "DATABASE",
    "DEALLOCATE",
    "DEFAULT",
    "DEFERRABLE",
    "DELETE",
    "DESC",
    "DESCRIBE",
    "DISTINCT",
    "DO",
    "DROP",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXECUTE",
    "EXISTS",
    "EXTRACT",
    "FALSE",
    "FETCH",
    "FOLLOWING",
    "FOR",
    "FOREIGN",
    "FROM",
    "FULL",
    "GRANT",
    "GROUP",
    "GROUPING",
    "GSCLUSTER",
    "HAVING",
    "ILIKE",
    "IN",
    "INCREMENT",
    "INITIALLY",
    "INNER",
    "INSERT",
    "INTERSECT",
    "INTO",
    "IS",
    "ISSUE",
    "JOIN",
    "JSON_ARRAY",
    "JSON_EXISTS",
    "JSON_OBJECT",
    "JSON_QUERY",
    "JSON_TABLE",
    "JSON_VALUE",
    "LAMBDA",
    "LATERAL",
    "LEADING",
    "LEFT",
    "LIKE",
    "LIMIT",
    "LISTAGG",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "MINUS",
    "NATURAL",
    "NORMALIZE",
    "NOT",
    "NULL",
    "OF",
    "OFFSET",
    "ON",
    "ONLY",
    "OR",
    "ORDER",
    "ORGANIZATION",
    "OUTER",
    "PIVOT",
    "PIVOT_LONGER",
    "PIVOT_WIDER",
    "PLACING",
    "PREPARE",
    "PRIMARY",
    "QUALIFY",
    "RECURSIVE",
    "REFERENCES",
    "REGEXP",
    "RETURNING",
    "REVOKE",
    "RIGHT",
    "RLIKE",
    "ROLLUP",
    "ROW",
    "ROWS",
    "SAMPLE",
    "SCHEMA",
    "SELECT",
    "SET",
    "SHOW",
    "SKIP",
    "SOME",
    "START",
    "SUMMARIZE",
    "SYMMETRIC",
    "TABLE",
    "TABLESAMPLE",
    "THEN",
    "TO",
    "TRAILING",
    "TRIGGER",
    "TRIM",
    "TRUE",
    "TRY_CAST",
    "UESCAPE",
    "UNION",
    "UNIQUE",
    "UNNEST",
    "UNPIVOT",
    "UPDATE",
    "USING",
    "VALUES",
    "VARIADIC",
    "VIEW",
    "WHEN",
    "WHENEVER",
    "WHERE",
    "WINDOW",
    "WITH",
];

fn is_reserved(value: &str) -> bool {
    let upper = value.to_ascii_uppercase();
    RESERVED.binary_search(&upper.as_str()).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relation(catalog: Option<&str>, schema: &str) -> Relation {
        Relation {
            catalog: catalog.map(str::to_string),
            schema: schema.to_string(),
            table: "events".to_string(),
        }
    }

    #[test]
    fn reserved_words_are_sorted_for_lookup() {
        assert!(RESERVED.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn plain_source_names_stay_bare() {
        assert_eq!(
            source_name(&relation(Some("iceberg"), "raw")).to_string(),
            "iceberg.raw.events"
        );
        assert_eq!(
            source_name(&relation(None, "raw")).to_string(),
            "raw.events"
        );
    }

    #[test]
    fn a_branch_catalog_is_quoted() {
        assert_eq!(
            source_name(&relation(Some("iceberg_pipeline-run-abc"), "raw")).to_string(),
            "\"iceberg_pipeline-run-abc\".raw.events"
        );
    }

    #[test]
    fn a_reserved_word_is_quoted() {
        assert_eq!(
            source_name(&relation(None, "default")).to_string(),
            "\"default\".events"
        );
        assert_eq!(
            source_name(&relation(None, "Order")).to_string(),
            "\"Order\".events"
        );
    }

    #[test]
    fn model_targets_are_quoted_like_their_ddl() {
        let target = relation(Some("lake"), "default");
        assert_eq!(target_name(&target).to_string(), target.sql());
        assert_eq!(
            target_name(&target).to_string(),
            "\"lake\".\"default\".\"events\""
        );
    }

    #[test]
    fn a_quote_inside_a_name_is_doubled() {
        let name = source_name(&Relation {
            catalog: None,
            schema: "my schema".to_string(),
            table: "a\"b".to_string(),
        });
        assert_eq!(name.to_string(), "\"my schema\".\"a\"\"b\"");
    }
}
