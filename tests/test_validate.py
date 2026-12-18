"""Owner: Member 2 (Data quality). Row-level rules and file-level rejection."""
import pytest

from chronos.validate import FileRejected, parse_key, read_csv, validate
from conftest import ITEMS, ORDERS, PAY_B1


def test_orders_quarantine_reasons():
    valid, bad = validate(read_csv(ORDERS.encode(), "orders"), "orders")
    assert len(valid) == 3 and len(bad) == 2
    assert set(bad.error_reason) == {"MISSING_KEY:order_id", "INVALID_TIMESTAMP:order_purchase_timestamp"}


def test_negative_price_and_zero_payment_are_quarantined():
    _, bad_items = validate(read_csv(ITEMS.encode(), "order_items"), "order_items")
    assert list(bad_items.error_reason) == ["NEGATIVE_PRICE"]
    _, bad_pay = validate(read_csv(PAY_B1.encode(), "order_payments"), "order_payments")
    assert list(bad_pay.error_reason) == ["NON_POSITIVE_PAYMENT"]


def test_unknown_table_rejected():
    with pytest.raises(FileRejected):
        parse_key("bronze/sellers/batch_id=1/x.csv")


def test_wrong_schema_rejected():
    with pytest.raises(FileRejected, match="SCHEMA_MISMATCH"):
        read_csv(b"foo,bar\n1,2\n", "orders")
