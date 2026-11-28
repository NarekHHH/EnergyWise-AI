import pandas as pd
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"

CHUNK_SIZE = 100_000

power_columns = [
    "Aggregate",
    *[f"Appliance{i}" for i in range(1, 10)]
]

DTYPES = {
    "Unix": "int64",
    **{col: "float32" for col in power_columns}
}

files = [
    RAW_DIR / "RAW_House1_Part1.csv",
    RAW_DIR / "RAW_House1_Part2.csv"
]

total_rows = 0
missing_values = None
negative_values = None
min_values = None
max_values = None
sum_values = None
count_values = None
columns = None
dtypes = None

duplicate_rows = 0
duplicate_unix = 0
unordered_rows = 0

previous_row = None
interval_counts = {}
time_offset_counts = {}
gap_counts = {
    "1-15 seconds": 0,
    "16-60 seconds": 0,
    "1-5 minutes": 0,
    "5-60 minutes": 0,
    "1-24 hours": 0,
    "More than 24 hours": 0
}

max_gap = 0

missing_run = {col: 0 for col in power_columns}

max_missing_run = {col: 0 for col in power_columns}

missing_run_counts = {col: 0 for col in power_columns}

for file in files:

    print(f"\nProcessing: {file.name}")

    for i, chunk in enumerate(
            pd.read_csv(
                file,
                chunksize=CHUNK_SIZE,
                dtype=DTYPES
            )
    ):

        chunk["Time"] = pd.to_datetime(
            chunk["Time"],
            errors="coerce"
        )
        # Timestamp validation

        unix_time = pd.to_datetime(
            chunk["Unix"],
            unit="s"
        )

        time_difference = (
                chunk["Time"] - unix_time
        ).dt.total_seconds()

        for offset, count in time_difference.value_counts().items():
            time_offset_counts[offset] = (
                    time_offset_counts.get(offset, 0) + count
            )

        del unix_time
        del time_difference

        # 1. Columns and data types
        if columns is None:
            columns = chunk.columns.tolist()
            dtypes = chunk.dtypes

        if chunk.columns.tolist() != columns:
            raise ValueError("Columns do not match")

        # 2. Total rows
        total_rows += len(chunk)

        # Duplicate and timestamp analysis

        if previous_row is not None:
            check_chunk = pd.concat(
                [previous_row, chunk],
                ignore_index=True
            )
        else:
            check_chunk = chunk

        # Full duplicates
        duplicate_rows += check_chunk.duplicated().sum()

        # Duplicate timestamps
        duplicate_unix += check_chunk["Unix"].duplicated().sum()

        # Time intervals
        intervals = check_chunk["Unix"].diff().dropna()

        # Time gap analysis
        gap_counts["1-15 seconds"] += (
            (intervals > 0) & (intervals <= 15)
        ).sum()

        gap_counts["16-60 seconds"] += (
            (intervals > 15) & (intervals <= 60)
        ).sum()

        gap_counts["1-5 minutes"] += (
            (intervals > 60) & (intervals <= 300)
        ).sum()

        gap_counts["5-60 minutes"] += (
            (intervals > 300) & (intervals <= 3600)
        ).sum()

        gap_counts["1-24 hours"] += (
            (intervals > 3600) & (intervals <= 86400)
        ).sum()

        gap_counts["More than 24 hours"] += (
            intervals > 86400
        ).sum()

        if not intervals.empty:
            max_gap = max(max_gap, intervals.max())

        # Chronological order
        unordered_rows += (intervals < 0).sum()

        # Count intervals
        for interval, count in intervals.value_counts().items():
            interval_counts[interval] = (
                    interval_counts.get(interval, 0) + count
            )

        # Save last row for next chunk
        previous_row = chunk.tail(1).copy()

        del check_chunk
        del intervals
        # 3. Missing values
        current_missing = chunk.isna().sum()

        if missing_values is None:
            missing_values = current_missing
        else:
            missing_values += current_missing

        # Missing values sequence analysis

        for col in power_columns:

            for is_missing in chunk[col].isna().to_numpy():

                if is_missing:

                    if missing_run[col] == 0:
                        missing_run_counts[col] += 1

                    missing_run[col] += 1

                    max_missing_run[col] = max(
                        max_missing_run[col],
                        missing_run[col]
                    )

                else:
                    missing_run[col] = 0

        # 4. Numeric columns
        numeric = chunk.select_dtypes(include="number")

        # 5. Negative values
        current_negative = (numeric < 0).sum()

        if negative_values is None:
            negative_values = current_negative
        else:
            negative_values += current_negative

        # 6. Minimum and maximum values
        if min_values is None:
            min_values = numeric.min()
            max_values = numeric.max()
        else:
            min_values = pd.concat(
                [min_values, numeric.min()], axis=1
            ).min(axis=1)

            max_values = pd.concat(
                [max_values, numeric.max()], axis=1
            ).max(axis=1)

        # 7. Sum and count for mean calculation
        if sum_values is None:
            sum_values = numeric.sum()
            count_values = numeric.count()
        else:
            sum_values += numeric.sum()
            count_values += numeric.count()

        print(f"Chunk {i + 1}: {len(chunk)} rows")

        del numeric
        del chunk


# Final results

print("\n========== DATA ANALYSIS ==========")

print("\nShape:")
print((total_rows, len(columns)))

print("\nColumns:")
print(columns)

print("\nInitial data types:")
print(dtypes)

print("\nMissing values:")
print(missing_values)

print("\nMissing values (%):")
print(missing_values / total_rows * 100)

print("\nNegative values:")
print(negative_values)

print("\nMinimum values:")
print(min_values)

print("\nMaximum values:")
print(max_values)

print("\nMean values:")
print(sum_values / count_values)

print("\n========== DUPLICATE ANALYSIS ==========")

print("\nFull duplicates:")
print(duplicate_rows)

print("\nDuplicate Unix timestamps:")
print(duplicate_unix)

print("\nUnordered timestamps:")
print(unordered_rows)

print("\nTop 15 time intervals (seconds):")
print(
    pd.Series(interval_counts)
    .sort_values(ascending=False)
    .head(15)
)
print("\n========== TIMESTAMP VALIDATION ==========")

print("\nTime differences (seconds):")

print(
    pd.Series(time_offset_counts)
    .sort_values(ascending=False)
    .head(15)
)
print("\n========== TIME GAP ANALYSIS ==========")

print("\nGap distribution:")
print(pd.Series(gap_counts))

print("\nMaximum gap (seconds):")
print(max_gap)

print("\nMaximum gap (hours):")
print(max_gap / 3600)

print("\nMaximum gap (days):")
print(max_gap / 86400)
print("\n========== MISSING VALUES ANALYSIS ==========")

missing_report = pd.DataFrame({
    "Missing count": missing_values,
    "Missing percent": missing_values / total_rows * 100,
    "Missing sequences": pd.Series(missing_run_counts),
    "Longest sequence": pd.Series(max_missing_run)
})

print(missing_report.loc[power_columns].to_string())
print("\n========== COMPLETED ==========")