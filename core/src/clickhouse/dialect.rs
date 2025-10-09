use datafusion::common::Result;
use datafusion::logical_expr::sqlparser::ast;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::unparser::{dialect::Dialect as UnparserDialect, Unparser};

/// ClickHouse SQL dialect implementation for DataFusion. Used for containing specifics of the Clickhouse SQL
#[derive(Default, Debug)]
pub struct ClickHouseDialect;

impl ClickHouseDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    /// Generate SQL from a LogicalPlan using ClickHouse dialect
    pub fn plan_to_sql(&self, plan: &LogicalPlan) -> Result<String> {
        let unparser = Unparser::new(self);
        let statement = unparser.plan_to_sql(plan)?;
        Ok(statement.to_string())
    }

    /// Get function name mapping for ClickHouse-specific functions
    pub fn map_function_name(&self, datafusion_name: &str) -> String {
        match datafusion_name.to_lowercase().as_str() {
            "array_agg" => "groupArray".to_string(),
            "to_date" => "toDate".to_string(),
            "to_timestamp" => "toDateTime".to_string(),
            "arraymap" => "arrayMap".to_string(),
            // Add more mappings as needed
            _ => datafusion_name.to_string(),
        }
    }
}

impl Dialect for ClickHouseDialect {
    fn is_identifier_start(&self, ch: char) -> bool {
        // See https://clickhouse.com/docs/en/sql-reference/syntax/#syntax-identifiers
        ch.is_ascii_lowercase() || ch.is_ascii_uppercase() || ch == '_'
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.is_identifier_start(ch) || ch.is_ascii_digit()
    }

    fn supports_string_literal_backslash_escape(&self) -> bool {
        true
    }

    fn supports_select_wildcard_except(&self) -> bool {
        true
    }

    fn describe_requires_table_keyword(&self) -> bool {
        true
    }

    fn require_interval_qualifier(&self) -> bool {
        true
    }

    fn supports_limit_comma(&self) -> bool {
        true
    }

    fn supports_insert_table_function(&self) -> bool {
        true
    }

    fn supports_insert_format(&self) -> bool {
        true
    }

    fn supports_numeric_literal_underscores(&self) -> bool {
        true
    }

    // ClickHouse uses this for some FORMAT expressions in `INSERT` context, e.g. when inserting
    // with FORMAT JSONEachRow a raw JSON key-value expression is valid and expected.
    //
    // [ClickHouse formats](https://clickhouse.com/docs/en/interfaces/formats)
    fn supports_dictionary_syntax(&self) -> bool {
        true
    }

    /// See <https://clickhouse.com/docs/en/sql-reference/functions#higher-order-functions---operator-and-lambdaparams-expr-function>
    fn supports_lambda_functions(&self) -> bool {
        true
    }

    fn supports_from_first_select(&self) -> bool {
        true
    }

    /// See <https://clickhouse.com/docs/en/sql-reference/statements/select/order-by>
    fn supports_order_by_all(&self) -> bool {
        true
    }

    // See <https://clickhouse.com/docs/en/sql-reference/aggregate-functions/grouping_function#grouping-sets>
    fn supports_group_by_expr(&self) -> bool {
        true
    }

    /// See <https://clickhouse.com/docs/en/sql-reference/statements/select/group-by#rollup-modifier>
    fn supports_group_by_with_modifier(&self) -> bool {
        true
    }
}

impl UnparserDialect for ClickHouseDialect {
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        Some('`')
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        true
    }

    fn scalar_function_to_sql_overrides(
        &self,
        _unparser: &Unparser,
        _func_name: &str,
        _args: &[datafusion::logical_expr::Expr],
    ) -> Result<Option<ast::Expr>> {
        //Placeholder for a real implementation of function overrides. For the moment simply has few hardcoded values
        Ok(None)
    }
}
