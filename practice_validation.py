import pandas as pd

def validate_payments(df):

    df["payment_value"] = pd.to_numeric(
        df["payment_value"],
        errors="coerce"
    )

    df["error_reason"] = ""

    df.loc[
        df["order_id"].isna(),
        "error_reason"
    ] = "MISSING_ORDER_ID"

    df.loc[
        df["payment_value"].isna(),
        "error_reason"
    ] = "INVALID_NUMBER"

    df.loc[
        df["payment_value"] <= 0,
        "error_reason"
    ] = "NON_POSITIVE_PAYMENT"

    valid = df[df["error_reason"] == ""].copy()

    quarantine = df[df["error_reason"] != ""].copy()

    return valid, quarantine

data = {
    "order_id": ["O101", "O102", "O103", None, "O105"],
    "payment_value": [500, -200, "abc", 700, 1000]
}

df = pd.DataFrame(data)

valid, quarantine = validate_payments(df)

print("VALID RECORDS:")
print(valid)

print("\nQUARANTINED RECORDS:")
print(quarantine)