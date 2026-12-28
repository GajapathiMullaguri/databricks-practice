"""Data quality rules, defined once and used by the pipeline, quarantine and tests."""

# Rows failing any of these are dropped from silver and kept in quarantine.
ORDER_DROP_RULES = {
    "has_order_id": "order_id IS NOT NULL",
    "has_customer_id": "customer_id IS NOT NULL",
    "positive_quantity": "quantity > 0",
    "positive_price": "unit_price > 0",
    "has_order_ts": "order_ts IS NOT NULL",
}

# Rows failing these are kept, but counted in the pipeline's quality metrics.
ORDER_WARN_RULES = {
    "known_status": "status IN ('PLACED', 'SHIPPED', 'DELIVERED', 'CANCELLED')",
}

CUSTOMER_DROP_RULES = {
    "has_customer_id": "customer_id IS NOT NULL",
    "known_operation": "op IN ('INSERT', 'UPDATE', 'DELETE')",
}

PRODUCT_DROP_RULES = {
    "has_product_id": "product_id IS NOT NULL",
    "positive_list_price": "list_price > 0",
}

# A violation here means our own logic is wrong, so the update fails.
GOLD_FAIL_RULES = {"non_negative_revenue": "revenue >= 0"}


def invalid_predicate(rules: dict) -> str:
    """SQL condition matching rows that break at least one rule (NULL counts as broken)."""
    passed = " AND ".join(f"({rule})" for rule in rules.values())
    return f"NOT coalesce({passed}, false)"


def failed_rules_expr(rules: dict) -> str:
    """SQL expression giving the names of the broken rules, comma separated."""
    cases = ", ".join(
        f"CASE WHEN NOT coalesce({rule}, false) THEN '{name}' END" for name, rule in rules.items()
    )
    return f"concat_ws(',', {cases})"
