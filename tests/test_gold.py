"""Owner: Member 4 (Gold reconciliation & KPIs)."""
import pandas as pd

from conftest import PAY_B2, fact, put


def test_batch1_state(lake):
    f = fact(lake)
    assert f.loc["o1", "reconciliation_status"] == "MATCHED"          # 35 == 35
    assert f.loc["o2", "reconciliation_status"] == "UNPAID_PENDING"   # zero payment quarantined
    assert f.loc["o3", "reconciliation_status"] == "UNPAID_PENDING"
    assert f.loc["o3", "expected_total"] == 110.0                     # negative-price item quarantined
    assert bool(f.loc["o1", "is_late_delivery"]) is True
    assert pd.isna(f.loc["o3", "is_late_delivery"]) and pd.isna(f.loc["o3", "delivery_delay_days"])


def test_batch2_transition_and_idempotency(lake):
    key = "bronze/order_payments/batch_id=b2/order_payments.csv"
    put(lake, key, PAY_B2)
    f = fact(lake)
    assert f.loc["o2", "reconciliation_status"] == "MATCHED"
    assert f.loc["o2", "previous_reconciliation_status"] == "UNPAID_PENDING"
    assert f.loc["o3", "reconciliation_status"] == "AMOUNT_MISMATCH"
    assert f.loc["ghost", "reconciliation_status"] == "ORPHAN_PAYMENT"
    snapshot = (len(f), round(f.paid_total.sum(), 2), round(f.expected_total.sum(), 2))

    put(lake, key, PAY_B2)  # replay
    f2 = fact(lake)
    assert (len(f2), round(f2.paid_total.sum(), 2), round(f2.expected_total.sum(), 2)) == snapshot
    assert f2.loc["o2", "previous_reconciliation_status"] == "UNPAID_PENDING"


def test_kpis_count_repeat_buyer_once(lake):
    put(lake, "bronze/order_payments/batch_id=b2/p.csv", PAY_B2)
    agg = lake.read_table("gold", "agg_state_monthly_kpis")
    sp = agg[(agg.purchase_year == 2017) & (agg.purchase_month == 10) & (agg.customer_state == "SP")].iloc[0]
    assert sp.total_orders == 2 and sp.unique_customers == 1  # c1 and c2 are both customer_unique_id u1
