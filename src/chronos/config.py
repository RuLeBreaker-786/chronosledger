"""Table contracts: schemas, natural keys and validation rules for every source table.

Everything table-specific lives here so the rest of the pipeline is metadata-driven.
"""

# Lake layout (prefixes inside one bucket / one local folder)
BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
QUARANTINE = "quarantine"

# Partition columns used in silver/ and gold/ (derived from order_purchase_timestamp).
PART_COLS = ["purchase_year", "purchase_month"]
# Rows that cannot be tied to an order yet (orphan payments, early-arriving children)
# land in this sentinel partition and are promoted once their order shows up.
UNKNOWN_PART = (0, 0)

MONEY_TOLERANCE = 0.01

TABLES = {
    "orders": {
        "columns": [
            "order_id", "customer_id", "order_status", "order_purchase_timestamp",
            "order_approved_at", "order_delivered_carrier_date",
            "order_delivered_customer_date", "order_estimated_delivery_date",
        ],
        "required_columns": ["order_id", "customer_id", "order_purchase_timestamp"],
        "keys": ["order_id"],
        "not_null": ["order_id", "customer_id"],
        "timestamps_required": ["order_purchase_timestamp"],
        "timestamps_optional": [
            "order_approved_at", "order_delivered_carrier_date",
            "order_delivered_customer_date", "order_estimated_delivery_date",
        ],
        "ints": [],
        "floats": [],
        "checks": [],
    },
    "order_items": {
        "columns": [
            "order_id", "order_item_id", "product_id", "seller_id",
            "shipping_limit_date", "price", "freight_value",
        ],
        "required_columns": ["order_id", "order_item_id", "price", "freight_value"],
        "keys": ["order_id", "order_item_id"],
        "not_null": ["order_id", "order_item_id"],
        "timestamps_required": [],
        "timestamps_optional": ["shipping_limit_date"],
        "ints": ["order_item_id"],
        "floats": ["price", "freight_value"],
        # (column, rule, error_reason)
        "checks": [("price", "lt0", "NEGATIVE_PRICE"), ("freight_value", "lt0", "NEGATIVE_FREIGHT")],
    },
    "order_payments": {
        "columns": [
            "order_id", "payment_sequential", "payment_type",
            "payment_installments", "payment_value",
        ],
        "required_columns": ["order_id", "payment_sequential", "payment_value"],
        "keys": ["order_id", "payment_sequential"],
        "not_null": ["order_id", "payment_sequential"],
        "timestamps_required": [],
        "timestamps_optional": [],
        "ints": ["payment_sequential", "payment_installments"],
        "floats": ["payment_value"],
        "checks": [("payment_value", "le0", "NON_POSITIVE_PAYMENT")],
    },
    "customers": {
        "columns": [
            "customer_id", "customer_unique_id", "customer_zip_code_prefix",
            "customer_city", "customer_state",
        ],
        "required_columns": ["customer_id", "customer_unique_id"],
        "keys": ["customer_id"],
        "not_null": ["customer_id", "customer_unique_id"],
        "timestamps_required": [],
        "timestamps_optional": [],
        "ints": [],
        "floats": [],
        "checks": [],
    },
}

# Child tables are partitioned by the purchase month of their parent order.
CHILD_TABLES = ["order_items", "order_payments", "customers"]

GOLD_FACT = "fact_order_reconciliation"
GOLD_AGG = "agg_state_monthly_kpis"
