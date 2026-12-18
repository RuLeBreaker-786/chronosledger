import pandas as pd

NATURAL_KEYS = {
    "orders": ["order_id"],
    "customers": ["customer_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"]
}


def upsert(existing, incoming, table):

    keys = NATURAL_KEYS[table]

    combined = pd.concat(
        [existing, incoming],
        ignore_index=True
    )

    result = combined.drop_duplicates(
        subset=keys,
        keep="last"
    )

    return result.reset_index(drop=True)


existing = pd.DataFrame({
    "order_id": ["O101", "O102"],
    "payment_sequential": [1, 1],
    "payment_value": [500, 700]
})

incoming = pd.DataFrame({
    "order_id": ["O101", "O102", "O103"],
    "payment_sequential": [1, 1, 1],
    "payment_value": [500, 800, 900]
})

result = upsert(existing, incoming, "order_payments")

print(result)
print("Total:", result["payment_value"].sum())

replay = upsert(result, incoming, "order_payments")

print("Replay total:", replay["payment_value"].sum())