//! Relation extraction from parsed SQL.
//!
//! The extractor walks the real AST rather than searching text. It tracks CTE
//! scope so that a CTE name is never mistaken for a workspace relation, and
//! because it only looks at table references, column aliases and table aliases
//! cannot create false dependencies.

use std::ops::ControlFlow;

use sqlparser::ast::TableFactor;
use sqlparser::ast::{ObjectName, Query, Statement, Visit, Visitor};

/// A relation name as written in SQL, split into its dotted components.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelationName {
    parts: Vec<String>,
}

impl RelationName {
    /// Construct a relation name from dotted components.
    ///
    /// Returns `None` when there are no components or any component is empty.
    pub fn new(parts: Vec<String>) -> Option<Self> {
        if parts.is_empty() || parts.iter().any(|part| part.is_empty()) {
            return None;
        }
        Some(Self { parts })
    }

    pub fn parts(&self) -> &[String] {
        &self.parts
    }

    /// Whether the name has no schema qualifier, e.g. `results`.
    pub fn is_simple(&self) -> bool {
        self.parts.len() == 1
    }

    /// The name as written, e.g. `assay.results`.
    pub fn as_dotted(&self) -> String {
        self.parts.join(".")
    }

    /// The final component, e.g. `results`.
    pub fn last(&self) -> &str {
        self.parts.last().expect("relation names are non-empty")
    }
}

impl std::fmt::Display for RelationName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.as_dotted())
    }
}

/// A relation reference found in a model's SQL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtractedRelation {
    pub name: RelationName,
}

impl ExtractedRelation {
    pub fn new(name: RelationName) -> Self {
        Self { name }
    }
}

/// Extract all table relations referenced by a sequence of statements.
///
/// Relations are returned in source order. CTE names are excluded.
pub fn extract_relations(statements: &[Statement]) -> Vec<ExtractedRelation> {
    let mut visitor = RelationVisitor::default();
    for statement in statements {
        // The visitor cannot fail; `Break` is the unit type.
        let _ = statement.visit(&mut visitor);
    }
    visitor
        .relations
        .into_iter()
        .map(ExtractedRelation::new)
        .collect()
}

/// The calls such as `read_csv('orders.csv')` or `iceberg_scan(...)` that read
/// data from outside the catalog, as written. Data that they read can change
/// without a relation to look at.
pub fn extract_file_reads(statements: &[Statement]) -> Vec<String> {
    let mut reads = Vec::new();
    for statement in statements {
        let mut visitor = FileReadVisitor { reads: &mut reads };
        let _ = statement.visit(&mut visitor);
    }
    reads.sort();
    reads.dedup();
    reads
}

/// The CTE names a visitor can see, kept while it walks nested queries.
///
/// A CTE body sees the CTEs before it, but not itself unless the clause is
/// `WITH RECURSIVE`: `with orders as (select * from orders)` reads the
/// relation `orders`.
#[derive(Debug, Default)]
pub struct CteScopes {
    scopes: Vec<CteScope>,
}

#[derive(Debug, Default)]
struct CteScope {
    names: Vec<String>,
    recursive: bool,
    /// How many CTE bodies the walk has entered. A query's CTE bodies are its
    /// first child queries, in order.
    entered: usize,
    /// How many of `names` can be seen from where the walk is.
    visible: usize,
}

impl CteScopes {
    /// Call when the walk enters `query`.
    pub fn enter(&mut self, query: &Query) {
        if let Some(parent) = self.scopes.last_mut() {
            if parent.entered < parent.names.len() {
                parent.visible = parent.entered + usize::from(parent.recursive);
                parent.entered += 1;
            }
        }
        let mut scope = CteScope::default();
        if let Some(with) = &query.with {
            scope.recursive = with.recursive;
            scope.names = with
                .cte_tables
                .iter()
                .map(|cte| cte.alias.name.value.clone())
                .collect();
        }
        self.scopes.push(scope);
    }

    /// Call when the walk leaves a query.
    pub fn leave(&mut self) {
        self.scopes.pop();
        if let Some(parent) = self.scopes.last_mut() {
            parent.visible = parent.entered;
        }
    }

    /// Whether `name` is a CTE where the walk is, rather than a relation.
    pub fn contains(&self, name: &RelationName) -> bool {
        name.is_simple()
            && self.scopes.iter().any(|scope| {
                scope.names[..scope.visible]
                    .iter()
                    .any(|cte| cte.eq_ignore_ascii_case(name.last()))
            })
    }
}

struct FileReadVisitor<'a> {
    reads: &'a mut Vec<String>,
}

impl Visitor for FileReadVisitor<'_> {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        let (name, args) = match factor {
            TableFactor::Table {
                name,
                args: Some(args),
                ..
            } => (name, &args.args),
            TableFactor::Function { name, args, .. } => (name, args),
            _ => return ControlFlow::Continue(()),
        };
        let function = name.0.last().and_then(|part| part.as_ident());
        let function = function.map(|ident| ident.value.to_ascii_lowercase());
        if function.is_some_and(|function| {
            function.starts_with("read_")
                || function.ends_with("_scan")
                || function.ends_with("_query")
        }) {
            let args: Vec<String> = args.iter().map(ToString::to_string).collect();
            self.reads.push(format!("{name}({})", args.join(", ")));
        }
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct RelationVisitor {
    ctes: CteScopes,
    relations: Vec<RelationName>,
}

impl Visitor for RelationVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        self.ctes.enter(query);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.ctes.leave();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, args, .. } = factor {
            // Table-valued functions (`FROM unnest(...)`) are not relations.
            if args.is_none() {
                self.record(name);
            }
        }
        ControlFlow::Continue(())
    }
}

impl RelationVisitor {
    fn record(&mut self, name: &ObjectName) {
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
            .collect();
        let Some(relation) = RelationName::new(parts) else {
            return;
        };
        if self.ctes.contains(&relation) {
            return;
        }
        self.relations.push(relation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::{parse_statements, Dialect};

    fn relations(sql: &str) -> Vec<String> {
        let statements = parse_statements(sql, Dialect::Generic).expect("valid sql");
        extract_relations(&statements)
            .into_iter()
            .map(|relation| relation.name.as_dotted())
            .collect()
    }

    #[test]
    fn extracts_from_and_join_relations() {
        assert_eq!(
            relations("select * from assay.results r join shared.samples s using (sample_id)"),
            vec!["assay.results", "shared.samples"]
        );
    }

    #[test]
    fn ignores_table_aliases() {
        assert_eq!(
            relations("select r.sample_id from assay.results as r"),
            vec!["assay.results"]
        );
    }

    #[test]
    fn ignores_cte_names() {
        assert_eq!(
            relations(
                "with raw as (select * from external.raw_results) \
                 select * from raw"
            ),
            vec!["external.raw_results"]
        );
    }

    #[test]
    fn a_cte_body_reads_the_relation_it_is_named_after() {
        assert_eq!(
            relations("with orders as (select * from orders) select * from orders"),
            vec!["orders"]
        );
        // A later CTE is not visible yet; an earlier one is.
        assert_eq!(
            relations("with a as (select * from b), b as (select * from a) select * from b"),
            vec!["b"]
        );
        assert_eq!(
            relations(
                "with recursive n as (select 1 as i union all select i + 1 from n) \
                 select * from n"
            ),
            Vec::<String>::new()
        );
    }

    #[test]
    fn cte_names_ignore_case() {
        assert_eq!(
            relations("with Recent as (select * from raw.orders) select * from recent"),
            vec!["raw.orders"]
        );
    }

    #[test]
    fn nested_query_shadowing_workspace_model_is_ignored() {
        // `assay.raw` is a real relation, but the local CTE named `raw` must
        // not be treated as one.
        assert_eq!(
            relations("select * from (with raw as (select * from external.x) select * from raw) t"),
            vec!["external.x"]
        );
    }

    #[test]
    fn extracts_subqueries_in_expressions() {
        assert_eq!(
            relations(
                "select * from assay.results \
                 where sample_id in (select sample_id from lims.samples)"
            ),
            vec!["assay.results", "lims.samples"]
        );
    }

    #[test]
    fn extracts_schema_qualified_names() {
        assert_eq!(
            relations("select * from catalog.schema.table_name"),
            vec!["catalog.schema.table_name"]
        );
    }

    #[test]
    fn ignores_table_functions() {
        assert_eq!(
            relations("select * from unnest(array[1, 2, 3])"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn finds_calls_that_read_files() {
        let statements = parse_statements(
            "with a as (select * from read_csv('a.csv', header = true)) \
             select * from a join range(3) on true join iceberg_scan('b') on true",
            Dialect::Generic,
        )
        .expect("valid sql");
        assert_eq!(
            extract_file_reads(&statements),
            ["iceberg_scan('b')", "read_csv('a.csv', header = true)"]
        );
    }
}
