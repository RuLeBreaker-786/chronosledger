"""Owner: Member 3 (Silver layer). Idempotent upserts and out-of-order arrival."""
from chronos.storage import LocalStorage
from conftest import ORDERS, PAY_B1, PAY_B2, fact, put


def test_replay_does_not_inflate_silver(lake):
    before = len(lake.read_table("silver", "order_payments"))
    r = put(lake, "bronze/order_payments/batch_id=b1/order_payments.csv", PAY_B1)
    assert r["rows_inserted"] == 0
    assert len(lake.read_table("silver", "order_payments")) == before


def test_late_payment_is_inserted_once(lake):
    key = "bronze/order_payments/batch_id=b2/p.csv"
    first = put(lake, key, PAY_B2)
    again = put(lake, key, PAY_B2)
    assert first["rows_inserted"] > 0 and again["rows_inserted"] == 0


def test_out_of_order_children_are_promoted(tmp_path):
    st = LocalStorage(str(tmp_path))
    put(st, "bronze/order_payments/batch_id=b1/p.csv", PAY_B1)
    assert fact(st).reconciliation_status.eq("ORPHAN_PAYMENT").all()   # order not seen yet
    put(st, "bronze/orders/batch_id=b1/o.csv", ORDERS)
    f = fact(st)
    assert "ORPHAN_PAYMENT" not in set(f.reconciliation_status)
    assert f.loc["o1", "paid_total"] == 35.0
