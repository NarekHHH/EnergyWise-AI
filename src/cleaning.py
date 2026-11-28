import duckdb
from pathlib import Path

# 1. Paths
BASE_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = BASE_DIR / "data" / "raw"
CLEANED_DIR = BASE_DIR / "data" / "cleaned"
TEMP_DIR = BASE_DIR / "data" / "temp"

CLEANED_DIR.mkdir(parents=True, exist_ok=True)
TEMP_DIR.mkdir(parents=True, exist_ok=True)

files = [
    str(RAW_DIR / "RAW_House1_Part1.csv"),
    str(RAW_DIR / "RAW_House1_Part2.csv") ]

output_path = CLEANED_DIR / "House1.parquet"

# 2. DuckDB connection
con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

con.execute(
    "SET temp_directory = ?",
    [str(TEMP_DIR)]
)

# 3. Read both files
con.read_csv(files).create_view("raw_data")

# 4. Count original rows
original_rows = con.execute("""
    SELECT COUNT(*)
    FROM raw_data
""").fetchone()[0]

print("Original rows:", original_rows)

# 5. Remove full duplicates and sort
print("Removing duplicates and sorting...")

con.execute("""
    CREATE VIEW cleaned_data AS
    SELECT DISTINCT *
    FROM raw_data
""")

# 6. Save result
con.execute("""
    COPY (
        SELECT *
        FROM cleaned_data
        ORDER BY Unix
    )
    TO ?
    (FORMAT PARQUET, COMPRESSION ZSTD)
""", [str(output_path)])

# 7. Count cleaned rows
cleaned_rows = con.execute("""
    SELECT COUNT(*)
    FROM read_parquet(?)
""", [str(output_path)]).fetchone()[0]

# 8. Final report
print("\n========== CLEANING REPORT ==========")

print("Original rows:", original_rows)
print("Cleaned rows:", cleaned_rows)
print("Removed duplicates:", original_rows - cleaned_rows)

print("Removed duplicates (%):",
      (original_rows - cleaned_rows) / original_rows * 100)

print("Saved to:", output_path)
# 9. Duplicate timestamp analysis

print("\n========== UNIX DUPLICATE ANALYSIS ==========")

unix_report = con.execute("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT Unix) AS unique_timestamps,
        COUNT(*) - COUNT(DISTINCT Unix) AS duplicate_timestamps
    FROM read_parquet(?)
""", [str(output_path)]).df()

print(unix_report.to_string(index=False))


# Analyze conflicting Aggregate values

conflict_report = con.execute("""
    WITH normalized AS (
        SELECT
            Unix,
            CASE
                WHEN isfinite(CAST(Aggregate AS DOUBLE))
                THEN CAST(Aggregate AS DOUBLE)
                ELSE NULL
            END AS power
        FROM read_parquet(?)
    ),

    grouped AS (
        SELECT
            Unix,
            COUNT(*) AS row_count,
            COUNT(power) AS valid_count,
            COUNT(DISTINCT power) AS unique_values,
            MIN(power) AS min_power,
            MAX(power) AS max_power
        FROM normalized
        GROUP BY Unix
        HAVING COUNT(*) > 1
    )

    SELECT
        COUNT(*) AS repeated_timestamps,

        COUNT(*) FILTER (
            WHERE unique_values > 1
        ) AS conflicting_timestamps,

        COUNT(*) FILTER (
            WHERE valid_count = 0
        ) AS all_missing,

        AVG(max_power - min_power) FILTER (
            WHERE unique_values > 1
        ) AS mean_difference,

        MEDIAN(max_power - min_power) FILTER (
            WHERE unique_values > 1
        ) AS median_difference,

        MAX(max_power - min_power) FILTER (
            WHERE unique_values > 1
        ) AS max_difference

    FROM grouped
""", [str(output_path)]).df()

print("\nAggregate conflicts:")
print(conflict_report.to_string(index=False))
# Conflict distribution analysis

distribution = con.execute("""
    WITH grouped AS (
        SELECT
            Unix,
            MAX(Aggregate) - MIN(Aggregate) AS difference
        FROM read_parquet(?)
        WHERE isfinite(CAST(Aggregate AS DOUBLE))
        GROUP BY Unix
        HAVING COUNT(DISTINCT Aggregate) > 1
    )

    SELECT
        COUNT(*) FILTER (
            WHERE difference <= 5
        ) AS up_to_5W,

        COUNT(*) FILTER (
            WHERE difference > 5 AND difference <= 10
        ) AS up_to_10W,

        COUNT(*) FILTER (
            WHERE difference > 10 AND difference <= 50
        ) AS up_to_50W,

        COUNT(*) FILTER (
            WHERE difference > 50 AND difference <= 100
        ) AS up_to_100W,

        COUNT(*) FILTER (
            WHERE difference > 100 AND difference <= 500
        ) AS up_to_500W,

        COUNT(*) FILTER (
            WHERE difference > 500 AND difference <= 1000
        ) AS up_to_1000W,

        COUNT(*) FILTER (
            WHERE difference > 1000
        ) AS over_1000W

    FROM grouped
""", [str(output_path)]).df()

print("\n========== CONFLICT DISTRIBUTION ==========")

print(distribution.T.to_string(header=False))
# 10. Aggregate timestamp resolution

CONFLICT_THRESHOLD = 50

resolved_path = CLEANED_DIR / "House1_resolved.parquet"

print("\nResolving Aggregate conflicts...")

con.execute("""
    COPY (
        WITH normalized AS (
            SELECT
                Unix,
                CASE
                    WHEN isfinite(CAST(Aggregate AS DOUBLE))
                    THEN CAST(Aggregate AS DOUBLE)
                    ELSE NULL
                END AS power
            FROM read_parquet(?)
        ),

        grouped AS (
            SELECT
                Unix,
                COUNT(*) AS source_rows,
                AVG(power) AS mean_power,
                MIN(power) AS min_power,
                MAX(power) AS max_power
            FROM normalized
            GROUP BY Unix
        )

        SELECT
            Unix,

            to_timestamp(Unix) AS Time,

            CAST(
                CASE
                    WHEN max_power - min_power > ?
                    THEN NULL
                    ELSE mean_power
                END AS FLOAT
            ) AS Aggregate,

            min_power AS Aggregate_min,
            max_power AS Aggregate_max,

            max_power - min_power AS conflict_difference,

            COALESCE(
                max_power - min_power > ?,
                FALSE
            ) AS conflict_flag,

            source_rows

        FROM grouped
        ORDER BY Unix
    )

    TO ?
    (FORMAT PARQUET, COMPRESSION ZSTD)

""", [
    str(output_path),
    CONFLICT_THRESHOLD,
    CONFLICT_THRESHOLD,
    str(resolved_path)
])


# 11. Validation

resolution_report = con.execute("""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT Unix) AS unique_timestamps,

        COUNT(*) - COUNT(DISTINCT Unix)
            AS duplicate_timestamps,

        COUNT(*) FILTER (
            WHERE Aggregate IS NULL
        ) AS missing_aggregate,

        COUNT(*) FILTER (
            WHERE conflict_flag
        ) AS flagged_conflicts

    FROM read_parquet(?)
""", [str(resolved_path)]).df()

print("\n========== RESOLUTION REPORT ==========")

print(resolution_report.to_string(index=False))

print("\nSaved to:", resolved_path)
# 12. Interpolation analysis

MAX_INTERPOLATION_GAP = 60

interpolation_report = con.execute("""
    WITH neighbors AS (
        SELECT
            Unix,
            Aggregate,
            conflict_flag,

            MAX(
                CASE
                    WHEN Aggregate IS NOT NULL
                    THEN Unix
                END
            ) OVER (
                ORDER BY Unix
                ROWS BETWEEN UNBOUNDED PRECEDING
                AND CURRENT ROW
            ) AS previous_valid_time,

            MIN(
                CASE
                    WHEN Aggregate IS NOT NULL
                    THEN Unix
                END
            ) OVER (
                ORDER BY Unix
                ROWS BETWEEN CURRENT ROW
                AND UNBOUNDED FOLLOWING
            ) AS next_valid_time

        FROM read_parquet(?)
    )

    SELECT
        COUNT(*) AS total_missing,

        COUNT(*) FILTER (
            WHERE NOT conflict_flag
            AND next_valid_time - previous_valid_time <= ?
        ) AS can_interpolate,

        COUNT(*) FILTER (
            WHERE NOT conflict_flag
            AND next_valid_time - previous_valid_time > ?
        ) AS long_gaps,

        COUNT(*) FILTER (
            WHERE NOT conflict_flag
            AND (
                previous_valid_time IS NULL
                OR next_valid_time IS NULL
            )
        ) AS boundary_missing,

        COUNT(*) FILTER (
            WHERE conflict_flag
        ) AS conflict_missing

    FROM neighbors
    WHERE Aggregate IS NULL

""", [
    str(resolved_path),
    MAX_INTERPOLATION_GAP,
    MAX_INTERPOLATION_GAP
]).df()

print("\n========== INTERPOLATION ANALYSIS ==========")

print(interpolation_report.to_string(index=False))
# 13. Invalid values detection

invalid_report = con.execute("""
    SELECT
        COUNT(Aggregate) AS valid_measurements,

        COUNT(*) FILTER (
            WHERE Aggregate < 0
        ) AS negative_values,

        COUNT(*) FILTER (
            WHERE Aggregate = 0
        ) AS zero_values,

        MIN(Aggregate) AS min_power,
        MAX(Aggregate) AS max_power,
        AVG(Aggregate) AS mean_power,

        APPROX_QUANTILE(Aggregate, 0.50) AS p50,
        APPROX_QUANTILE(Aggregate, 0.95) AS p95,
        APPROX_QUANTILE(Aggregate, 0.99) AS p99,
        APPROX_QUANTILE(Aggregate, 0.999) AS p999,

        COUNT(*) FILTER (
            WHERE Aggregate > 5000
        ) AS over_5kW,

        COUNT(*) FILTER (
            WHERE Aggregate > 10000
        ) AS over_10kW,

        COUNT(*) FILTER (
            WHERE Aggregate > 15000
        ) AS over_15kW,

        COUNT(*) FILTER (
            WHERE Aggregate > 20000
        ) AS over_20kW

    FROM read_parquet(?)

""", [str(resolved_path)]).df()

print("\n========== INVALID VALUES ANALYSIS ==========")

print(invalid_report.T.to_string(header=False))
# 14. Outlier and consistency analysis

outlier_report = con.execute("""
    WITH neighbors AS (
        SELECT
            Unix,
            Aggregate,

            LAG(Aggregate) OVER (
                ORDER BY Unix
            ) AS previous_power,

            LEAD(Aggregate) OVER (
                ORDER BY Unix
            ) AS next_power,

            Unix - LAG(Unix) OVER (
                ORDER BY Unix
            ) AS previous_gap,

            LEAD(Unix) OVER (
                ORDER BY Unix
            ) - Unix AS next_gap

        FROM read_parquet(?)
    )

    SELECT
        COUNT(*) AS high_values,

        COUNT(*) FILTER (
            WHERE previous_power IS NOT NULL
            AND next_power IS NOT NULL
            AND previous_gap <= 30
            AND next_gap <= 30
        ) AS comparable_values,

        COUNT(*) FILTER (
            WHERE previous_power < 5000
            AND next_power < 5000
            AND previous_gap <= 30
            AND next_gap <= 30
        ) AS isolated_spikes,

        COUNT(*) FILTER (
            WHERE (
                previous_power > 10000
                AND previous_gap <= 30
            )
            OR (
                next_power > 10000
                AND next_gap <= 30
            )
        ) AS sustained_candidates,

        COUNT(*) FILTER (
            WHERE Aggregate > 20000
        ) AS extreme_values

    FROM neighbors
    WHERE Aggregate > 10000

""", [str(resolved_path)]).df()

print("\n========== OUTLIER ANALYSIS ==========")

print(outlier_report.T.to_string(header=False))


# Most frequent high power values

high_power_report = con.execute("""
    SELECT
        ROUND(Aggregate) AS power,
        COUNT(*) AS frequency

    FROM read_parquet(?)

    WHERE Aggregate > 10000

    GROUP BY ROUND(Aggregate)

    ORDER BY frequency DESC

    LIMIT 15

""", [str(resolved_path)]).df()

print("\n========== FREQUENT HIGH VALUES ==========")

print(high_power_report.to_string(index=False))
# 15. Missing values treatment and outlier flags

final_path = CLEANED_DIR / "House1_final.parquet"

print("\nInterpolating missing values...")

con.execute("""
    COPY (
        WITH neighbors AS (
            SELECT
                *,

                LAST_VALUE(
                    Aggregate IGNORE NULLS
                ) OVER previous_window AS prev_power,

                FIRST_VALUE(
                    Aggregate IGNORE NULLS
                ) OVER next_window AS next_power,

                MAX(
                    CASE WHEN Aggregate IS NOT NULL
                    THEN Unix END
                ) OVER previous_window AS prev_time,

                MIN(
                    CASE WHEN Aggregate IS NOT NULL
                    THEN Unix END
                ) OVER next_window AS next_time,

                LAG(Aggregate) OVER (
                    ORDER BY Unix
                ) AS lag_power,

                LEAD(Aggregate) OVER (
                    ORDER BY Unix
                ) AS lead_power,

                Unix - LAG(Unix) OVER (
                    ORDER BY Unix
                ) AS prev_gap,

                LEAD(Unix) OVER (
                    ORDER BY Unix
                ) - Unix AS next_gap

            FROM read_parquet(?)

            WINDOW

                previous_window AS (
                    ORDER BY Unix
                    ROWS BETWEEN UNBOUNDED PRECEDING
                    AND CURRENT ROW
                ),

                next_window AS (
                    ORDER BY Unix
                    ROWS BETWEEN CURRENT ROW
                    AND UNBOUNDED FOLLOWING
                )
        ),

        prepared AS (
            SELECT
                *,

                COALESCE(
                    Aggregate IS NULL
                    AND NOT conflict_flag
                    AND next_time - prev_time <= ?
                    AND next_time > prev_time
                    AND prev_power BETWEEN 0 AND 10000
                    AND next_power BETWEEN 0 AND 10000,
                    FALSE
                ) AS interpolated_flag

            FROM neighbors
        )

        SELECT
            Unix,
            Time,

            CAST(
                CASE
                    WHEN Aggregate < 0 THEN NULL

                    WHEN interpolated_flag THEN
                        prev_power +
                        (next_power - prev_power) *
                        (Unix - prev_time) /
                        (next_time - prev_time)

                    ELSE Aggregate
                END AS FLOAT
            ) AS Aggregate,

            Aggregate AS Aggregate_original,

            Aggregate_min,
            Aggregate_max,
            conflict_difference,
            conflict_flag,
            source_rows,

            interpolated_flag,

            COALESCE(
                Aggregate > 10000,
                FALSE
            ) AS high_power_flag,

            COALESCE(
                Aggregate > 20000,
                FALSE
            ) AS extreme_power_flag,

            COALESCE(
                Aggregate > 10000
                AND lag_power < 5000
                AND lead_power < 5000
                AND prev_gap <= 30
                AND next_gap <= 30,
                FALSE
            ) AS isolated_spike_flag

        FROM prepared

        ORDER BY Unix
    )

    TO ?
    (FORMAT PARQUET, COMPRESSION ZSTD)

""", [
    str(resolved_path),
    MAX_INTERPOLATION_GAP,
    str(final_path)
])

print("Saved to:", final_path)


# 16. Final validation

final_report = con.execute("""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT Unix) AS unique_timestamps,

        COUNT(*) - COUNT(DISTINCT Unix)
            AS duplicate_timestamps,

        COUNT(*) FILTER (
            WHERE Aggregate IS NULL
        ) AS remaining_missing,

        COUNT(*) FILTER (
            WHERE interpolated_flag
        ) AS interpolated_values,

        COUNT(*) FILTER (
            WHERE Aggregate < 0
        ) AS negative_values,

        COUNT(*) FILTER (
            WHERE conflict_flag
        ) AS conflict_values,

        COUNT(*) FILTER (
            WHERE high_power_flag
        ) AS high_power_values,

        COUNT(*) FILTER (
            WHERE extreme_power_flag
        ) AS extreme_power_values,

        COUNT(*) FILTER (
            WHERE isolated_spike_flag
        ) AS isolated_spikes,

        MIN(Aggregate) AS min_power,

        MAX(Aggregate) AS max_power,

        AVG(Aggregate) AS mean_power

    FROM read_parquet(?)

""", [str(final_path)]).df()

print("\n========== FINAL VALIDATION ==========")

print(final_report.T.to_string(header=False))
con.close()

print("\n========== COMPLETED ==========")