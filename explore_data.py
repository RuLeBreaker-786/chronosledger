from pathlib import Path
import pandas as pd

raw_dir = Path("data/raw")

for file in sorted(raw_dir.glob("*.csv")):
    df = pd.read_csv(file)

    print("\n" + "=" * 60)
    print("FILE:", file.name)
    print("ROWS:", len(df))
    print("COLUMNS:", len(df.columns))

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nFirst 3 records:")
    print(df.head(3).to_string(index=False))

    print("\nData types:")
    print(df.dtypes)

    print("\nMissing values:")
    print(df.isnull().sum())

    print("\nDuplicate rows:")
    print(df.duplicated().sum())