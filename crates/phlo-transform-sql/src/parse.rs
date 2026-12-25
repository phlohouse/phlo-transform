//! Thin wrapper around `sqlparser-rs`.
//!
//! Phase 0 focuses on Trino-first SQL. `sqlparser` has no dedicated Trino
//! dialect, so the permissive `GenericDialect` is used for Trino/native SQL
//! while DuckDB and PostgreSQL can opt into their dialects.

use sqlparser::ast::{ArrayElemTypeDef, DataType, Statement};
use sqlparser::dialect::{
    ClickHouseDialect, Dialect as SqlparserDialect, DuckDbDialect, GenericDialect,
    PostgreSqlDialect,
};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

/// SQL dialect used when parsing a model.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Dialect {
    /// Permissive ANSI dialect, the default and the closest fit for Trino.
    #[default]
    Generic,
    /// Alias for [`Dialect::Generic`] kept so callers can be explicit about
    /// Trino-first intent.
    Trino,
    DuckDb,
    PostgreSql,
    ClickHouse,
}

impl Dialect {
    fn to_sqlparser(self) -> Box<dyn SqlparserDialect> {
        match self {
            Dialect::Generic | Dialect::Trino => Box::new(GenericDialect {}),
            Dialect::DuckDb => Box::new(DuckDbDialect {}),
            Dialect::PostgreSql => Box::new(PostgreSqlDialect {}),
            Dialect::ClickHouse => Box::new(ClickHouseDialect {}),
        }
    }
}

/// A SQL parse failure.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SqlParseError {
    message: String,
}

impl SqlParseError {
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Whether `text` is a type that some engine has (`uuid`, `varchar[]`), rather than
/// a name nobody knows.
pub fn is_sql_type(text: &str) -> bool {
    let Ok(mut parser) = Parser::new(&DuckDbDialect {}).try_with_sql(text) else {
        return false;
    };
    let Ok(parsed) = parser.parse_data_type() else {
        return false;
    };
    let mut element = &parsed;
    while let DataType::Array(
        ArrayElemTypeDef::SquareBracket(inner, _) | ArrayElemTypeDef::AngleBracket(inner),
    ) = element
    {
        element = inner;
    }
    parser.peek_token_ref().token == Token::EOF && !matches!(element, DataType::Custom(..))
}

/// Parse a SQL string into zero or more statements.
pub fn parse_statements(sql: &str, dialect: Dialect) -> Result<Vec<Statement>, SqlParseError> {
    Parser::parse_sql(dialect.to_sqlparser().as_ref(), sql).map_err(|error| SqlParseError {
        message: error.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tells_types_from_misspelt_ones() {
        for text in [
            "uuid",
            "varchar[]",
            "utinyint",
            "interval",
            "json",
            "struct(a int)",
        ] {
            assert!(is_sql_type(text), "{text}");
        }
        for text in ["bigintt", "bigint x", "strng[]", ""] {
            assert!(!is_sql_type(text), "{text}");
        }
    }
}
