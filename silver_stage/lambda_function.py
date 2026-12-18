import json
import pandas as pd

from chronos import config, silver
from chronos.storage import S3Storage
from chronos import gold
from chronos.validate import parse_key, read_csv, validate


def lambda_handler(event, context):

    for record in event["Records"]:

        message = json.loads(record["body"])
        bucket = message["detail"]["bucket"]["name"]
        key = message["detail"]["object"]["key"]

        if not key.startswith("bronze/") or not key.endswith(".csv"):
            continue

        storage = S3Storage(bucket)

        table, batch = parse_key(key)

        df = read_csv(storage.read_bytes(key), table)

        valid, bad = validate(df, table)

        # Quarantine invalid records
        filename = key.split("/")[-1].removesuffix(".csv")
        qkey = f"quarantine/source_table={table}/{batch}__{filename}.parquet"

        if not bad.empty:
            bad["source_file"] = key
            bad["batch_id"] = batch
            bad["quarantined_at"] = pd.Timestamp.now(tz="UTC").tz_localize(None)
            storage.write_parquet(qkey, bad)
        elif storage.exists(qkey):
            storage.delete(qkey)

        # Load existing order information
        order_map = silver.load_order_map(storage)

        # Upsert valid records
        touched, stats = silver.upsert(
            storage, table, valid, order_map
        )

        # Promote previously unmatched records
        if table == "orders":
            order_map = silver.load_order_map(storage)

            for child in config.CHILD_TABLES:
                touched |= silver.promote_unknown(
                    storage, child, order_map
                )
        else:
            touched |= silver.promote_unknown(
                storage, table, order_map
            )

        print("Table:", table)
        print("Statistics:", stats)
        print("Partitions touched:", sorted(touched))

        gold_stats = gold.refresh(
            storage, touched, batch
        )

        print("Gold statistics:", gold_stats)

    return {"status": "success"}