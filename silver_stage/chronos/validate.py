"""Stage 2a: parse a raw CSV, validate every row, split into (valid typed rows, quarantined rows).

File-level problems (unreadable file, unknown table, missing columns) raise FileRejected -> the
message goes to the DLQ. Row-level problems never raise: the row is quarantined with error_reason.
"""
from __future__ import annotations

import io
import json

import numpy as np
import pandas as pd

from . import config


class FileRejected(Exception):
    """A whole file is unprocessable (poison). Routed to the DLQ, never retried."""


def parse_key(key: str) -> tuple[str, str]:
    """bronze/<table>/batch_id=<batch>/<file>.csv -> (table, batch_id)"""
    parts = key.split("/")
    if len(parts) < 3 or parts[0] != config.BRONZE:
        raise FileRejected(f"KEY_LAYOUT_INVALID: expected bronze/<table>/batch_id=<id>/<file>.csv, got {key}")
    table = parts[1]
    if table not in config.TABLES:
        raise FileRejected(f"UNKNOWN_TABLE: '{table}' is not one of {sorted(config.TABLES)}")
    batch = next((p.split("=", 1)[1] for p in parts if p.startswith("batch_id=")), "unknown")
    return table, batch


def read_csv(raw: bytes, table: str) -> pd.DataFrame:
    if not raw or not raw.strip():
        raise FileRejected("EMPTY_FILE")
    try:
        df = pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False, na_values=[""],
                         on_bad_lines="error", encoding="utf-8")
    except Exception as e:  # noqa: BLE001 - any parser failure means poison file
        raise FileRejected(f"UNPARSEABLE_CSV: {type(e).__name__}: {str(e)[:200]}") from e
    df.columns = [c.strip().strip('"') for c in df.columns]
    missing = [c for c in config.TABLES[table]["required_columns"] if c not in df.columns]
    if missing:
        raise FileRejected(f"SCHEMA_MISMATCH: missing required columns {missing}")
    for c in config.TABLES[table]["columns"]:  # optional columns may be absent -> add as null
        if c not in df.columns:
            df[c] = np.nan
    df = df[config.TABLES[table]["columns"]]
    return df.apply(lambda s: s.str.strip() if pd.api.types.is_string_dtype(s) else s)


def _ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", format="ISO8601")


def validate(df: pd.DataFrame, table: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    spec = config.TABLES[table]
    raw = df.copy()
    errors = pd.Series([[] for _ in range(len(df))], index=df.index, dtype=object)

    def flag(mask, reason):
        for i in mask[mask].index:
            errors.at[i].append(reason)

    typed = df.copy()
    for c in spec["not_null"]:
        flag(df[c].isna(), f"MISSING_KEY:{c}" if c in spec["keys"] else f"MISSING_VALUE:{c}")

    for c in spec["timestamps_required"]:
        typed[c] = _ts(df[c])
        flag(df[c].notna() & typed[c].isna(), f"INVALID_TIMESTAMP:{c}")
        flag(df[c].isna(), f"MISSING_VALUE:{c}")
    for c in spec["timestamps_optional"]:  # null is allowed (e.g. not delivered yet); garbage is not
        typed[c] = _ts(df[c])
        flag(df[c].notna() & typed[c].isna(), f"INVALID_TIMESTAMP:{c}")

    for c in spec["ints"] + spec["floats"]:
        typed[c] = pd.to_numeric(df[c], errors="coerce")
        flag(df[c].notna() & typed[c].isna(), f"INVALID_NUMBER:{c}")
    for c in spec["floats"]:
        if c in spec["required_columns"]:
            flag(df[c].isna(), f"MISSING_VALUE:{c}")

    for col, rule, reason in spec["checks"]:
        v = typed[col]
        flag((v < 0) if rule == "lt0" else (v <= 0), reason)

    bad = errors.map(len) > 0
    valid = typed[~bad].copy()
    for c in spec["ints"]:
        valid[c] = valid[c].astype("Int64")
    for c in spec["floats"]:
        valid[c] = valid[c].astype(float).round(2)

    q = raw[bad]
    quarantine = pd.DataFrame({
        "source_row_number": (q.index + 2).astype("int64"),  # +2 => 1-based line incl. header
        "error_reason": errors[bad].map(lambda e: ";".join(dict.fromkeys(e))),
        "raw_record": q.apply(lambda r: json.dumps({k: (None if pd.isna(v) else v) for k, v in r.items()}),
                              axis=1) if len(q) else pd.Series(dtype=str),
    })
    return valid.reset_index(drop=True), quarantine.reset_index(drop=True)
