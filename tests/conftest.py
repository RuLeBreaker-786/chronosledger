"""Shared fixtures: a tiny hand-made Olist-like dataset small enough to verify by hand."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from chronos.pipeline import process_object  # noqa: E402
from chronos.storage import LocalStorage  # noqa: E402

ORDERS = """order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date
o1,c1,delivered,2017-10-02 10:56:33,,,2017-10-20 10:00:00,2017-10-18 00:00:00
o2,c2,delivered,2017-10-05 10:00:00,,,2017-10-10 00:00:00,2017-10-18 00:00:00
o3,c3,shipped,2018-01-05 10:00:00,,,,2018-01-30 00:00:00
,c9,delivered,2018-01-05 10:00:00,,,,2018-01-30 00:00:00
o4,c4,delivered,not-a-date,,,,2018-01-30 00:00:00
"""
ITEMS = """order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value
o1,1,p,s,2017-10-03 00:00:00,10.00,2.00
o1,2,p,s,2017-10-03 00:00:00,20.00,3.00
o2,1,p,s,2017-10-03 00:00:00,50.00,5.00
o3,1,p,s,2017-10-03 00:00:00,100.00,10.00
o3,2,p,s,2017-10-03 00:00:00,-1.00,10.00
"""
CUSTOMERS = """customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state
c1,u1,1,sp,SP
c2,u1,1,sp,SP
c3,u3,1,rio,RJ
"""
PAY_B1 = """order_id,payment_sequential,payment_type,payment_installments,payment_value
o1,1,credit_card,1,20.00
o1,2,voucher,1,15.00
o2,1,boleto,1,0
"""
PAY_B2 = """order_id,payment_sequential,payment_type,payment_installments,payment_value
o2,1,boleto,1,55.00
o3,1,credit_card,1,99.00
o1,1,credit_card,1,20.00
ghost,1,credit_card,1,42.00
"""




def put(st, key, text):
    st.write_bytes(key, text.encode())
    return process_object(st, key)


def fact(st):
    return st.read_table("gold", "fact_order_reconciliation").set_index("order_id")


@pytest.fixture
def lake(tmp_path):
    """A lake after Batch 1 has been fully processed."""
    st = LocalStorage(str(tmp_path))
    for t, body in (("orders", ORDERS), ("customers", CUSTOMERS), ("order_items", ITEMS), ("order_payments", PAY_B1)):
        put(st, f"bronze/{t}/batch_id=b1/{t}.csv", body)
    return st
