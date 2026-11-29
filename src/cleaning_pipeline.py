import duckdb
import re
import time
from pathlib import Path

# 1. Project directories

BASE_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = BASE_DIR / "data" / "raw"
CLEANED_DIR = BASE_DIR / "data" / "cleaned"
TEMP_DIR = BASE_DIR / "data" / "temp"

CLEANED_DIR.mkdir(parents=True, exist_ok=True)
TEMP_DIR.mkdir(parents=True, exist_ok=True)


# 2. Configuration

MEMORY_LIMIT = "512MB"
THREADS = 2

CONFLICT_THRESHOLD = 50
MAX_INTERPOLATION_GAP = 60

# Appliance cleaning configuration

APPLIANCE_MIN_CONFLICT = 5
APPLIANCE_RELATIVE_CONFLICT = 0.05

APPLIANCE_HIGH_POWER = 5000
APPLIANCE_MAX_POWER = 10000

APPLIANCE_INTERPOLATION_GAP = 30

TEST_MODE = True
TEST_HOUSE = 2

# Pipeline settings

RUN_DIAGNOSTICS = False
RUN_ACCURACY_TEST = False
SKIP_COMPLETED_HOUSES = True


# 3. Automatic file detection

def discover_houses():
    houses = {}

    pattern = re.compile(
        r"RAW_House_?(\d+)_Part(\d+)\.csv"
    )

    for file in RAW_DIR.glob("*.csv"):
        match = pattern.fullmatch(file.name)

        if match:
            house_id = int(match.group(1))
            part_id = int(match.group(2))

            houses.setdefault(house_id, []).append(
                (part_id, file)
            )

    return {
        house_id: [
            file for _, file in sorted(parts)
        ]
        for house_id, parts in sorted(houses.items())
    }

# 4. Database connection

def create_connection():
    con = duckdb.connect()

    con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    con.execute(f"SET threads = {THREADS}")
    con.execute("SET preserve_insertion_order = false")
    con.execute(
        "SET temp_directory = ?",
        [str(TEMP_DIR)]
    )

    return con

# 5. Remove full duplicates

def remove_duplicates(con, house_id, files):
    start = time.perf_counter()

    output_path = CLEANED_DIR / f"House{house_id}.parquet"

    con.read_csv(
        [str(file) for file in files]
    ).create_view("raw_data", replace=True)

    raw_count = con.execute("""
        SELECT COUNT(*)
        FROM raw_data
    """).fetchone()[0]

    con.execute("""
        COPY (
            SELECT DISTINCT *
            FROM raw_data
            ORDER BY Unix
        )
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """, [str(output_path)])

    cleaned_count = con.execute("""
        SELECT COUNT(*)
        FROM read_parquet(?)
    """, [str(output_path)]).fetchone()[0]

    removed = raw_count - cleaned_count

    percentage = (
        removed / raw_count * 100
        if raw_count else 0
    )

    elapsed = time.perf_counter() - start

    print(f"\nHouse {house_id}")
    print(f"Original rows: {raw_count:,}")
    print(f"Cleaned rows: {cleaned_count:,}")
    print(f"Removed duplicates: {removed:,}")
    print(f"Removed percentage: {percentage:.4f}%")
    print(f"Execution time: {elapsed:.2f} seconds")
    print(f"Saved to: {output_path}")

    return output_path

# 6. Timestamp conflict analysis

def analyze_timestamp_conflicts(con, input_path):
    start = time.perf_counter()

    con.execute("""
        CREATE OR REPLACE TEMP VIEW cleaned_data AS
        SELECT *
        FROM read_parquet(
            '{}'
        )
    """.format(str(input_path).replace("'", "''")))

    result = con.execute("""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT Unix) AS unique_timestamps
        FROM cleaned_data
    """).fetchone()

    total_rows, unique_timestamps = result

    con.execute("""
        CREATE OR REPLACE TEMP TABLE timestamp_groups AS

        WITH normalized AS (
            SELECT
                Unix,
                CASE
                    WHEN isfinite(CAST(Aggregate AS DOUBLE))
                    THEN CAST(Aggregate AS DOUBLE)
                    ELSE NULL
                END AS power
            FROM cleaned_data
        )

        SELECT
            Unix,
            COUNT(*) AS source_rows,
            COUNT(power) AS valid_rows,
            MIN(power) AS min_power,
            MAX(power) AS max_power,
            MAX(power) - MIN(power) AS difference
        FROM normalized
        GROUP BY Unix
        HAVING COUNT(*) > 1
    """)

    stats = con.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE difference > 0),
            COUNT(*) FILTER (WHERE valid_rows = 0),
            AVG(difference) FILTER (WHERE difference > 0),
            MEDIAN(difference) FILTER (WHERE difference > 0),
            MAX(difference)
        FROM timestamp_groups
    """).fetchone()

    print("\n========== TIMESTAMP ANALYSIS ==========")

    print(f"Total rows: {total_rows:,}")
    print(f"Unique timestamps: {unique_timestamps:,}")
    print(f"Extra rows: {total_rows - unique_timestamps:,}")
    print(f"Repeated timestamp groups: {stats[0]:,}")
    print(f"Actual conflicts: {stats[1]:,}")
    print(f"Groups without valid power: {stats[2]:,}")
    print(f"Mean conflict difference: {stats[3]} W")
    print(f"Median conflict difference: {stats[4]} W")
    print(f"Maximum conflict difference: {stats[5]} W")

    distribution = con.execute("""
        SELECT
            COUNT(*) FILTER (
                WHERE difference > 0 AND difference <= 5
            ),
            COUNT(*) FILTER (
                WHERE difference > 5 AND difference <= 10
            ),
            COUNT(*) FILTER (
                WHERE difference > 10 AND difference <= 50
            ),
            COUNT(*) FILTER (
                WHERE difference > 50 AND difference <= 100
            ),
            COUNT(*) FILTER (
                WHERE difference > 100 AND difference <= 500
            ),
            COUNT(*) FILTER (
                WHERE difference > 500 AND difference <= 1000
            ),
            COUNT(*) FILTER (
                WHERE difference > 1000
            )
        FROM timestamp_groups
    """).fetchone()

    labels = [
        "0-5 W",
        "5-10 W",
        "10-50 W",
        "50-100 W",
        "100-500 W",
        "500-1000 W",
        ">1000 W"
    ]

    print("\nConflict distribution:")

    for label, count in zip(labels, distribution):
        print(f"{label}: {count:,}")

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 7. Timestamp conflict resolution

def resolve_timestamp_conflicts(con, house_id, input_path):
    start = time.perf_counter()

    output_path = (
        CLEANED_DIR / f"House{house_id}_resolved.parquet"
    )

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
                to_timestamp(Unix) AS Time,
                Unix,

                CAST(
                    CASE
                        WHEN max_power - min_power > ?
                        THEN NULL
                        ELSE mean_power
                    END AS FLOAT
                ) AS Aggregate,

                min_power AS Aggregate_min,
                max_power AS Aggregate_max,

                max_power - min_power
                    AS conflict_difference,

                COALESCE(
                    max_power - min_power > ?,
                    FALSE
                ) AS conflict_flag,

                source_rows

            FROM grouped
            ORDER BY Unix
        )
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """, [
        str(input_path),
        CONFLICT_THRESHOLD,
        CONFLICT_THRESHOLD,
        str(output_path)
    ])

    stats = con.execute("""
        SELECT
            COUNT(*),
            COUNT(DISTINCT Unix),
            COUNT(*) FILTER (
                WHERE Aggregate IS NULL
            ),
            COUNT(*) FILTER (
                WHERE conflict_flag
            ),
            COUNT(*) FILTER (
                WHERE Aggregate IS NULL
                AND NOT conflict_flag
            )
        FROM read_parquet(?)
    """, [str(output_path)]).fetchone()

    print("\n========== CONFLICT RESOLUTION ==========")

    print(f"House: {house_id}")
    print(f"Total rows: {stats[0]:,}")
    print(f"Unique timestamps: {stats[1]:,}")
    print(f"Remaining duplicates: {stats[0] - stats[1]:,}")
    print(f"Total missing Aggregate: {stats[2]:,}")
    print(f"Conflict missing: {stats[3]:,}")
    print(f"Ordinary missing: {stats[4]:,}")

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    print(f"Saved to: {output_path}")

    return output_path

# 8. Missing values analysis

def analyze_missing_values(con, input_path):
    start = time.perf_counter()

    stats = con.execute("""
        WITH neighbors AS (
            SELECT
                Unix,
                Aggregate,
                conflict_flag,

                MAX(
                    CASE
                        WHEN Aggregate IS NOT NULL
                        AND Aggregate >= 0
                        THEN Unix
                    END
                ) OVER (
                    ORDER BY Unix
                    ROWS BETWEEN UNBOUNDED PRECEDING
                    AND CURRENT ROW
                ) AS prev_time,

                MIN(
                    CASE
                        WHEN Aggregate IS NOT NULL
                        AND Aggregate >= 0
                        THEN Unix
                    END
                ) OVER (
                    ORDER BY Unix
                    ROWS BETWEEN CURRENT ROW
                    AND UNBOUNDED FOLLOWING
                ) AS next_time

            FROM read_parquet(?)
        )

        SELECT
            COUNT(*),

            COUNT(*) FILTER (
                WHERE conflict_flag
            ),

            COUNT(*) FILTER (
                WHERE NOT conflict_flag
                AND prev_time IS NOT NULL
                AND next_time IS NOT NULL
                AND next_time - prev_time <= ?
                AND next_time > prev_time
            ),

            COUNT(*) FILTER (
                WHERE NOT conflict_flag
                AND prev_time IS NOT NULL
                AND next_time IS NOT NULL
                AND next_time - prev_time > ?
            ),

            COUNT(*) FILTER (
                WHERE NOT conflict_flag
                AND (
                    prev_time IS NULL
                    OR next_time IS NULL
                )
            )

        FROM neighbors
        WHERE Aggregate IS NULL

    """, [
        str(input_path),
        MAX_INTERPOLATION_GAP,
        MAX_INTERPOLATION_GAP
    ]).fetchone()

    print("\n========== MISSING VALUES ANALYSIS ==========")

    print(f"Total missing: {stats[0]:,}")
    print(f"Conflict missing: {stats[1]:,}")
    print(f"Interpolation candidates: {stats[2]:,}")
    print(f"Long gaps: {stats[3]:,}")
    print(f"Boundary missing: {stats[4]:,}")

    percentage = (
        stats[2] / stats[0] * 100
        if stats[0] else 0
    )

    print(f"Potential recovery: {percentage:.2f}%")

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 9. Outlier analysis

def analyze_outliers(con, input_path):
    start = time.perf_counter()

    stats = con.execute("""
        SELECT
            COUNT(Aggregate),

            COUNT(*) FILTER (
                WHERE Aggregate < 0
            ),

            COUNT(*) FILTER (
                WHERE Aggregate = 0
            ),

            MIN(Aggregate),
            MAX(Aggregate),
            AVG(Aggregate),

            QUANTILE_CONT(Aggregate, 0.50),
            QUANTILE_CONT(Aggregate, 0.95),
            QUANTILE_CONT(Aggregate, 0.99),
            QUANTILE_CONT(Aggregate, 0.999),

            COUNT(*) FILTER (
                WHERE Aggregate > 5000
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 10000
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 15000
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 20000
            )

        FROM read_parquet(?)
    """, [str(input_path)]).fetchone()

    print("\n========== OUTLIER ANALYSIS ==========")

    print(f"Valid values: {stats[0]:,}")
    print(f"Negative values: {stats[1]:,}")
    print(f"Zero values: {stats[2]:,}")

    print(f"\nMinimum: {stats[3]:.2f} W")
    print(f"Maximum: {stats[4]:.2f} W")
    print(f"Mean: {stats[5]:.2f} W")

    print("\nPercentiles:")

    print(f"P50: {stats[6]:.2f} W")
    print(f"P95: {stats[7]:.2f} W")
    print(f"P99: {stats[8]:.2f} W")
    print(f"P99.9: {stats[9]:.2f} W")

    print("\nHigh power values:")

    print(f"> 5000 W: {stats[10]:,}")
    print(f"> 10000 W: {stats[11]:,}")
    print(f"> 15000 W: {stats[12]:,}")
    print(f"> 20000 W: {stats[13]:,}")

    spikes = con.execute("""
        WITH neighbors AS (
            SELECT
                Unix,
                Aggregate,

                LAG(Aggregate) OVER (
                    ORDER BY Unix
                ) AS prev_power,

                LEAD(Aggregate) OVER (
                    ORDER BY Unix
                ) AS next_power,

                LAG(Unix) OVER (
                    ORDER BY Unix
                ) AS prev_time,

                LEAD(Unix) OVER (
                    ORDER BY Unix
                ) AS next_time

            FROM read_parquet(?)
        )

        SELECT
            COUNT(*) FILTER (
                WHERE Aggregate > 10000
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 10000
                AND prev_power IS NOT NULL
                AND next_power IS NOT NULL
                AND Unix - prev_time <= 30
                AND next_time - Unix <= 30
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 10000
                AND prev_power BETWEEN 0 AND 5000
                AND next_power BETWEEN 0 AND 5000
                AND Unix - prev_time <= 30
                AND next_time - Unix <= 30
            ),

            COUNT(*) FILTER (
                WHERE Aggregate > 10000
                AND (
                    (
                        prev_power > 10000
                        AND Unix - prev_time <= 30
                    )
                    OR
                    (
                        next_power > 10000
                        AND next_time - Unix <= 30
                    )
                )
            )

        FROM neighbors
    """, [str(input_path)]).fetchone()

    print("\nSpike analysis:")

    print(f"High power points: {spikes[0]:,}")
    print(f"Comparable points: {spikes[1]:,}")
    print(f"Isolated spikes: {spikes[2]:,}")
    print(f"Sustained high candidates: {spikes[3]:,}")

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 10. Final cleaning and interpolation

def interpolate_missing_values(con, house_id, input_path):
    start = time.perf_counter()

    output_path = (
        CLEANED_DIR / f"House{house_id}_final.parquet"
    )

    con.execute("""
        COPY (
            WITH normalized AS (
                SELECT
                    *,
                    CASE
                        WHEN Aggregate >= 0
                        THEN Aggregate
                        ELSE NULL
                    END AS power
                FROM read_parquet(?)
            ),

            neighbors AS (
                SELECT
                    *,

                    LAST_VALUE(power IGNORE NULLS)
                    OVER (
                        ORDER BY Unix
                        ROWS BETWEEN UNBOUNDED PRECEDING
                        AND CURRENT ROW
                    ) AS prev_power,

                    FIRST_VALUE(power IGNORE NULLS)
                    OVER (
                        ORDER BY Unix
                        ROWS BETWEEN CURRENT ROW
                        AND UNBOUNDED FOLLOWING
                    ) AS next_power,

                    MAX(
                        CASE
                            WHEN power IS NOT NULL
                            THEN Unix
                        END
                    ) OVER (
                        ORDER BY Unix
                        ROWS BETWEEN UNBOUNDED PRECEDING
                        AND CURRENT ROW
                    ) AS prev_time,

                    MIN(
                        CASE
                            WHEN power IS NOT NULL
                            THEN Unix
                        END
                    ) OVER (
                        ORDER BY Unix
                        ROWS BETWEEN CURRENT ROW
                        AND UNBOUNDED FOLLOWING
                    ) AS next_time,

                    LAG(power) OVER (
                        ORDER BY Unix
                    ) AS lag_power,

                    LEAD(power) OVER (
                        ORDER BY Unix
                    ) AS lead_power,

                    LAG(Unix) OVER (
                        ORDER BY Unix
                    ) AS lag_time,

                    LEAD(Unix) OVER (
                        ORDER BY Unix
                    ) AS lead_time

                FROM normalized
            ),

            flags AS (
                SELECT
                    *,

                    COALESCE(
                        power IS NULL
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
                Time,
                Unix,

                CAST(
                    CASE
                        WHEN interpolated_flag
                        THEN prev_power
                            + (next_power - prev_power)
                            * (Unix - prev_time)
                            / (next_time - prev_time)
                        ELSE power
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
                    power > 10000,
                    FALSE
                ) AS high_power_flag,

                COALESCE(
                    power > 20000,
                    FALSE
                ) AS extreme_power_flag,

                COALESCE(
                    power > 10000
                    AND lag_power BETWEEN 0 AND 5000
                    AND lead_power BETWEEN 0 AND 5000
                    AND Unix - lag_time <= 30
                    AND lead_time - Unix <= 30,
                    FALSE
                ) AS isolated_spike_flag

            FROM flags
            ORDER BY Unix
        )
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """, [
        str(input_path),
        MAX_INTERPOLATION_GAP,
        str(output_path)
    ])

    print("\n========== INTERPOLATION ==========")
    print(f"House: {house_id}")

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    print(f"Saved to: {output_path}")

    return output_path

# 11. Final validation

def validate_final_data(con, input_path):
    start = time.perf_counter()

    stats = con.execute("""
        SELECT
            COUNT(*),
            COUNT(DISTINCT Unix),

            COUNT(*) FILTER (
                WHERE Aggregate IS NULL
            ),

            COUNT(*) FILTER (
                WHERE Aggregate < 0
            ),

            COUNT(*) FILTER (
                WHERE interpolated_flag
            ),

            COUNT(*) FILTER (
                WHERE conflict_flag
            ),

            COUNT(*) FILTER (
                WHERE high_power_flag
            ),

            COUNT(*) FILTER (
                WHERE extreme_power_flag
            ),

            COUNT(*) FILTER (
                WHERE isolated_spike_flag
            ),

            MIN(Aggregate),
            MAX(Aggregate),
            AVG(Aggregate)

        FROM read_parquet(?)
    """, [str(input_path)]).fetchone()

    print("\n========== FINAL VALIDATION ==========")

    print(f"Total rows: {stats[0]:,}")
    print(f"Unique timestamps: {stats[1]:,}")
    print(f"Duplicates: {stats[0] - stats[1]:,}")
    print(f"Remaining missing: {stats[2]:,}")
    print(f"Negative values: {stats[3]:,}")
    print(f"Interpolated values: {stats[4]:,}")
    print(f"Conflict flags: {stats[5]:,}")
    print(f"High power flags: {stats[6]:,}")
    print(f"Extreme power flags: {stats[7]:,}")
    print(f"Isolated spike flags: {stats[8]:,}")

    print(f"\nMinimum: {stats[9]} W")
    print(f"Maximum: {stats[10]} W")
    print(f"Mean: {stats[11]} W")

    missing_percentage = (
        stats[2] / stats[0] * 100
        if stats[0] else 0
    )

    print(
        f"\nRemaining missing percentage: "
        f"{missing_percentage:.4f}%"
    )

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 12. Appliance analysis

def analyze_appliances(con, input_path):
    start = time.perf_counter()

    print("\n========== APPLIANCE ANALYSIS ==========")

    for i in range(1, 10):
        column = f"Appliance{i}"

        stats = con.execute(f"""
            WITH normalized AS (
                SELECT
                    CASE
                        WHEN isfinite(
                            CAST({column} AS DOUBLE)
                        )
                        THEN CAST({column} AS DOUBLE)
                        ELSE NULL
                    END AS power

                FROM read_parquet(?)
            )

            SELECT
                COUNT(*),
                COUNT(power),

                COUNT(*) FILTER (
                    WHERE power IS NULL
                ),

                COUNT(*) FILTER (
                    WHERE power < 0
                ),

                COUNT(*) FILTER (
                    WHERE power = 0
                ),

                MIN(power),
                MAX(power),
                AVG(power),

                QUANTILE_CONT(power, 0.50),
                QUANTILE_CONT(power, 0.95),
                QUANTILE_CONT(power, 0.99),
                QUANTILE_CONT(power, 0.999)

            FROM normalized

        """, [str(input_path)]).fetchone()

        missing_percentage = (
            stats[2] / stats[0] * 100
            if stats[0] else 0
        )

        print(f"\n---------- {column} ----------")

        print(f"Total rows: {stats[0]:,}")
        print(f"Valid values: {stats[1]:,}")
        print(f"Missing values: {stats[2]:,}")
        print(f"Missing percentage: {missing_percentage:.2f}%")
        print(f"Negative values: {stats[3]:,}")
        print(f"Zero values: {stats[4]:,}")

        print(f"Minimum: {stats[5]} W")
        print(f"Maximum: {stats[6]} W")
        print(f"Mean: {stats[7]} W")

        print(f"P50: {stats[8]} W")
        print(f"P95: {stats[9]} W")
        print(f"P99: {stats[10]} W")
        print(f"P99.9: {stats[11]} W")

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 13. Appliance error and conflict analysis

def analyze_appliance_errors(con, input_path):
    start = time.perf_counter()

    print("\n========== APPLIANCE ERROR ANALYSIS ==========")

    for i in range(1, 10):
        column = f"Appliance{i}"

        print(f"\n---------- {column} ----------")

        stats = con.execute(f"""
            WITH normalized AS (
                SELECT
                    CASE
                        WHEN isfinite(
                            CAST({column} AS DOUBLE)
                        )
                        THEN CAST({column} AS DOUBLE)
                        ELSE NULL
                    END AS power,

                    CASE
                        WHEN isfinite(
                            CAST(Aggregate AS DOUBLE)
                        )
                        THEN CAST(Aggregate AS DOUBLE)
                        ELSE NULL
                    END AS total_power

                FROM read_parquet(?)
            )

            SELECT
                COUNT(*) FILTER (
                    WHERE power > 5000
                ),

                COUNT(*) FILTER (
                    WHERE power > 10000
                ),

                COUNT(*) FILTER (
                    WHERE power > 20000
                ),

                COUNT(*) FILTER (
                    WHERE power > 30000
                ),

                COUNT(*) FILTER (
                    WHERE power = 32767
                ),

                COUNT(*) FILTER (
                    WHERE power = 32768
                ),

                COUNT(*) FILTER (
                    WHERE power = 65534
                ),

                COUNT(*) FILTER (
                    WHERE power = 65535
                ),

                COUNT(*) FILTER (
                    WHERE power = 98301
                ),

                COUNT(*) FILTER (
                    WHERE power >= 0
                    AND total_power >= 0
                    AND power > total_power + 100
                )

            FROM normalized

        """, [str(input_path)]).fetchone()

        print("High power values:")

        print(f"> 5000 W: {stats[0]:,}")
        print(f"> 10000 W: {stats[1]:,}")
        print(f"> 20000 W: {stats[2]:,}")
        print(f"> 30000 W: {stats[3]:,}")

        print("\nSuspicious numerical values:")

        print(f"32767 W: {stats[4]:,}")
        print(f"32768 W: {stats[5]:,}")
        print(f"65534 W: {stats[6]:,}")
        print(f"65535 W: {stats[7]:,}")
        print(f"98301 W: {stats[8]:,}")

        print(
            f"Appliance exceeds Aggregate by >100 W: "
            f"{stats[9]:,}"
        )

        conflicts = con.execute(f"""
            WITH normalized AS (
                SELECT
                    Unix,

                    CASE
                        WHEN isfinite(
                            CAST({column} AS DOUBLE)
                        )
                        THEN CAST({column} AS DOUBLE)
                        ELSE NULL
                    END AS power

                FROM read_parquet(?)
            ),

            grouped AS (
                SELECT
                    Unix,
                    COUNT(power) AS valid_rows,
                    MAX(power) - MIN(power) AS difference

                FROM normalized
                GROUP BY Unix
                HAVING COUNT(*) > 1
            )

            SELECT
                COUNT(*) FILTER (
                    WHERE difference > 0
                ),

                COUNT(*) FILTER (
                    WHERE valid_rows = 0
                ),

                MEDIAN(difference) FILTER (
                    WHERE difference > 0
                ),

                MAX(difference),

                COUNT(*) FILTER (
                    WHERE difference > 0
                    AND difference <= 1
                ),

                COUNT(*) FILTER (
                    WHERE difference > 1
                    AND difference <= 5
                ),

                COUNT(*) FILTER (
                    WHERE difference > 5
                    AND difference <= 10
                ),

                COUNT(*) FILTER (
                    WHERE difference > 10
                    AND difference <= 50
                ),

                COUNT(*) FILTER (
                    WHERE difference > 50
                    AND difference <= 100
                ),

                COUNT(*) FILTER (
                    WHERE difference > 100
                )

            FROM grouped

        """, [str(input_path)]).fetchone()

        print("\nTimestamp conflicts:")

        print(f"Actual conflicts: {conflicts[0]:,}")
        print(f"Groups without valid power: {conflicts[1]:,}")
        print(f"Median difference: {conflicts[2]} W")
        print(f"Maximum difference: {conflicts[3]} W")

        print("\nConflict distribution:")

        print(f"0-1 W: {conflicts[4]:,}")
        print(f"1-5 W: {conflicts[5]:,}")
        print(f"5-10 W: {conflicts[6]:,}")
        print(f"10-50 W: {conflicts[7]:,}")
        print(f"50-100 W: {conflicts[8]:,}")
        print(f">100 W: {conflicts[9]:,}")

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 14. Appliance conflict resolution

def resolve_appliance_conflicts(con, house_id, input_path):
    start = time.perf_counter()

    output_paths = []

    print("\n========== APPLIANCE RESOLUTION ==========")

    for i in range(1, 10):
        column = f"Appliance{i}"

        output_path = (
            CLEANED_DIR /
            f"House{house_id}_{column}_resolved.parquet"
        )

        con.execute(f"""
            COPY (
                WITH normalized AS (
                    SELECT
                        Unix,

                        CASE
                            WHEN isfinite(
                                CAST({column} AS DOUBLE)
                            )
                            THEN CAST({column} AS DOUBLE)
                            ELSE NULL
                        END AS raw_power

                    FROM read_parquet(?)
                ),

                filtered AS (
                    SELECT
                        Unix,
                        raw_power,

                        CASE
                            WHEN raw_power BETWEEN 0 AND ?
                            THEN raw_power
                            ELSE NULL
                        END AS power,

                        COALESCE(
                            raw_power < 0
                            OR raw_power > ?,
                            FALSE
                        ) AS invalid_flag

                    FROM normalized
                ),

                grouped AS (
                    SELECT
                        Unix,

                        COUNT(*) AS source_rows,

                        AVG(power) AS mean_power,
                        MIN(power) AS min_power,
                        MAX(power) AS max_power,

                        MAX(raw_power) AS raw_max,

                        BOOL_OR(invalid_flag)
                            AS invalid_flag

                    FROM filtered
                    GROUP BY Unix
                ),

                conflicts AS (
                    SELECT
                        *,

                        GREATEST(
                            ?,
                            max_power * ?
                        ) AS conflict_threshold,

                        max_power - min_power
                            AS conflict_difference

                    FROM grouped
                )

                SELECT
                    Unix,

                    CAST(
                        CASE
                            WHEN conflict_difference
                                > conflict_threshold
                            THEN NULL
                            ELSE mean_power
                        END AS FLOAT
                    ) AS {column},

                    min_power,
                    max_power,
                    raw_max,

                    conflict_threshold,
                    conflict_difference,

                    COALESCE(
                        conflict_difference
                            > conflict_threshold,
                        FALSE
                    ) AS conflict_flag,

                    invalid_flag,

                    COALESCE(
                        max_power > ?,
                        FALSE
                    ) AS high_power_flag,

                    source_rows

                FROM conflicts
                ORDER BY Unix
            )

            TO ? (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )

        """, [
            str(input_path),
            APPLIANCE_MAX_POWER,
            APPLIANCE_MAX_POWER,
            APPLIANCE_MIN_CONFLICT,
            APPLIANCE_RELATIVE_CONFLICT,
            APPLIANCE_HIGH_POWER,
            str(output_path)
        ])

        stats = con.execute(f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT Unix),

                COUNT(*) FILTER (
                    WHERE {column} IS NULL
                ),

                COUNT(*) FILTER (
                    WHERE conflict_flag
                ),

                COUNT(*) FILTER (
                    WHERE invalid_flag
                ),

                COUNT(*) FILTER (
                    WHERE high_power_flag
                ),

                COUNT(*) FILTER (
                    WHERE {column} IS NULL
                    AND NOT conflict_flag
                    AND NOT invalid_flag
                ),

                MAX({column})

            FROM read_parquet(?)

        """, [str(output_path)]).fetchone()

        print(f"\n---------- {column} ----------")

        print(f"Total rows: {stats[0]:,}")
        print(f"Unique timestamps: {stats[1]:,}")
        print(f"Duplicates: {stats[0] - stats[1]:,}")
        print(f"Missing values: {stats[2]:,}")
        print(f"Conflict flags: {stats[3]:,}")
        print(f"Invalid flags: {stats[4]:,}")
        print(f"High power flags: {stats[5]:,}")
        print(f"Ordinary missing: {stats[6]:,}")
        print(f"Maximum power: {stats[7]} W")

        output_paths.append(output_path)

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    return output_paths

# 15. Appliance interpolation

def interpolate_appliances(con, house_id, input_paths):
    start = time.perf_counter()

    output_paths = []

    print("\n========== APPLIANCE INTERPOLATION ==========")

    for i, input_path in enumerate(input_paths, start=1):
        column = f"Appliance{i}"

        output_path = (
            CLEANED_DIR /
            f"House{house_id}_{column}_final.parquet"
        )

        con.execute(f"""
            COPY (
                WITH normalized AS (
                    SELECT
                        *,

                        CASE
                            WHEN NOT conflict_flag
                            AND NOT invalid_flag
                            AND NOT high_power_flag
                            AND {column} BETWEEN 0 AND ?
                            THEN {column}
                            ELSE NULL
                        END AS reliable_power

                    FROM read_parquet(?)
                ),

                segments AS (
                    SELECT
                        *,

                        SUM(
                            CASE
                                WHEN conflict_flag
                                OR invalid_flag
                                OR high_power_flag
                                THEN 1
                                ELSE 0
                            END
                        ) OVER (
                            ORDER BY Unix
                            ROWS BETWEEN UNBOUNDED PRECEDING
                            AND CURRENT ROW
                        ) AS segment_id

                    FROM normalized
                ),

                neighbors AS (
                    SELECT
                        *,

                        LAST_VALUE(
                            reliable_power IGNORE NULLS
                        ) OVER (
                            PARTITION BY segment_id
                            ORDER BY Unix
                            ROWS BETWEEN UNBOUNDED PRECEDING
                            AND CURRENT ROW
                        ) AS prev_power,

                        FIRST_VALUE(
                            reliable_power IGNORE NULLS
                        ) OVER (
                            PARTITION BY segment_id
                            ORDER BY Unix
                            ROWS BETWEEN CURRENT ROW
                            AND UNBOUNDED FOLLOWING
                        ) AS next_power,

                        MAX(
                            CASE
                                WHEN reliable_power IS NOT NULL
                                THEN Unix
                            END
                        ) OVER (
                            PARTITION BY segment_id
                            ORDER BY Unix
                            ROWS BETWEEN UNBOUNDED PRECEDING
                            AND CURRENT ROW
                        ) AS prev_time,

                        MIN(
                            CASE
                                WHEN reliable_power IS NOT NULL
                                THEN Unix
                            END
                        ) OVER (
                            PARTITION BY segment_id
                            ORDER BY Unix
                            ROWS BETWEEN CURRENT ROW
                            AND UNBOUNDED FOLLOWING
                        ) AS next_time

                    FROM segments
                ),

                flags AS (
                    SELECT
                        *,

                        COALESCE(
                            {column} IS NULL
                            AND NOT conflict_flag
                            AND NOT invalid_flag
                            AND NOT high_power_flag

                            AND next_time - prev_time <= ?
                            AND next_time > prev_time

                            AND (
                                (
                                    prev_power = 0
                                    AND next_power = 0
                                )
                                OR
                                (
                                    prev_power > 0
                                    AND next_power > 0
                                )
                            ),

                            FALSE

                        ) AS interpolated_flag

                    FROM neighbors
                )

                SELECT
                    Unix,

                    CAST(
                        CASE
                            WHEN interpolated_flag
                            THEN prev_power
                                + (next_power - prev_power)
                                * (Unix - prev_time)
                                / (next_time - prev_time)

                            ELSE {column}
                        END AS FLOAT
                    ) AS {column},

                    {column} AS original_power,

                    min_power,
                    max_power,
                    raw_max,

                    conflict_threshold,
                    conflict_difference,

                    conflict_flag,
                    invalid_flag,
                    high_power_flag,
                    interpolated_flag,

                    source_rows

                FROM flags
                ORDER BY Unix
            )

            TO ? (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )

        """, [
            APPLIANCE_HIGH_POWER,
            str(input_path),
            APPLIANCE_INTERPOLATION_GAP,
            str(output_path)
        ])

        stats = con.execute(f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT Unix),

                COUNT(*) FILTER (
                    WHERE original_power IS NULL
                ),

                COUNT(*) FILTER (
                    WHERE {column} IS NULL
                ),

                COUNT(*) FILTER (
                    WHERE interpolated_flag
                ),

                COUNT(*) FILTER (
                    WHERE conflict_flag
                ),

                COUNT(*) FILTER (
                    WHERE invalid_flag
                ),

                COUNT(*) FILTER (
                    WHERE {column} < 0
                ),

                MIN({column}),
                MAX({column}),
                AVG({column})

            FROM read_parquet(?)

        """, [str(output_path)]).fetchone()

        recovery = (
            stats[4] / stats[2] * 100
            if stats[2] else 0
        )

        remaining = (
            stats[3] / stats[0] * 100
            if stats[0] else 0
        )

        print(f"\n---------- {column} ----------")

        print(f"Total rows: {stats[0]:,}")
        print(f"Unique timestamps: {stats[1]:,}")
        print(f"Duplicates: {stats[0] - stats[1]:,}")

        print(f"Original missing: {stats[2]:,}")
        print(f"Remaining missing: {stats[3]:,}")
        print(f"Interpolated values: {stats[4]:,}")

        print(f"Conflict flags: {stats[5]:,}")
        print(f"Invalid flags: {stats[6]:,}")
        print(f"Negative values: {stats[7]:,}")

        print(f"Minimum: {stats[8]} W")
        print(f"Maximum: {stats[9]} W")
        print(f"Mean: {stats[10]} W")

        print(f"Recovery: {recovery:.2f}%")
        print(f"Remaining missing: {remaining:.4f}%")

        output_paths.append(output_path)

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    return output_paths

# 16. Merge Aggregate and Appliances

def merge_house_data(
    con,
    house_id,
    aggregate_path,
    appliance_paths
):
    start = time.perf_counter()

    print("\n========== MERGE HOUSE DATA ==========")

    current_path = aggregate_path

    for i, appliance_path in enumerate(
        appliance_paths, start=1
    ):
        column = f"Appliance{i}"

        output_path = (
            TEMP_DIR /
            f"House{house_id}_merge_{i}.parquet"
        )

        if i == len(appliance_paths):
            output_path = (
                CLEANED_DIR /
                f"House{house_id}_complete.parquet"
            )

        con.execute(f"""
            COPY (
                SELECT
                    a.*,

                    b.{column},

                    b.original_power
                        AS {column}_original,

                    b.conflict_flag
                        AS {column}_conflict_flag,

                    b.invalid_flag
                        AS {column}_invalid_flag,

                    b.high_power_flag
                        AS {column}_high_power_flag,

                    b.interpolated_flag
                        AS {column}_interpolated_flag

                FROM read_parquet(?) AS a

                FULL OUTER JOIN
                    read_parquet(?) AS b

                ON a.Unix = b.Unix

                WHERE CASE
                    WHEN a.Unix IS NULL
                        OR b.Unix IS NULL
                    THEN error('Timestamp mismatch')
                    ELSE TRUE
                END

                ORDER BY a.Unix
            )

            TO ? (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )

        """, [
            str(current_path),
            str(appliance_path),
            str(output_path)
        ])

        if current_path != aggregate_path:
            current_path.unlink()

        current_path = output_path

        print(f"{column}: merged successfully")

    stats = con.execute("""
        SELECT
            COUNT(*),
            COUNT(DISTINCT Unix)
        FROM read_parquet(?)

    """, [str(current_path)]).fetchone()

    print(f"\nHouse: {house_id}")
    print(f"Total rows: {stats[0]:,}")
    print(f"Unique timestamps: {stats[1]:,}")
    print(f"Duplicates: {stats[0] - stats[1]:,}")

    print(f"Saved to: {current_path}")

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    return current_path

# 17. Complete dataset validation

def validate_complete_dataset(con, input_path):
    start = time.perf_counter()

    print("\n========== COMPLETE DATASET VALIDATION ==========")

    schema = con.execute("""
        DESCRIBE SELECT *
        FROM read_parquet(?)
    """, [str(input_path)]).fetchall()

    stats = con.execute("""
        SELECT
            COUNT(*),
            COUNT(DISTINCT Unix),
            COUNT(*) FILTER (WHERE Unix IS NULL),
            MIN(Time),
            MAX(Time)
        FROM read_parquet(?)
    """, [str(input_path)]).fetchone()

    total_rows = stats[0]

    print(f"Total rows: {total_rows:,}")
    print(f"Total columns: {len(schema)}")
    print(f"Unique timestamps: {stats[1]:,}")
    print(f"Duplicates: {total_rows - stats[1]:,}")
    print(f"Missing Unix: {stats[2]:,}")

    print(f"Start date: {stats[3]}")
    print(f"End date: {stats[4]}")

    print("\n========== DATA TYPES ==========")

    for column in schema:
        print(f"{column[0]}: {column[1]}")

    print("\n========== POWER VALIDATION ==========")

    columns = ["Aggregate"] + [
        f"Appliance{i}" for i in range(1, 10)
    ]

    validation_errors = 0

    for column in columns:

        original_column = f"{column}_original"

        flag_column = (
            "interpolated_flag"
            if column == "Aggregate"
            else f"{column}_interpolated_flag"
        )

        power_stats = con.execute(f"""
            SELECT
                COUNT(*) FILTER (
                    WHERE {column} IS NULL
                ),

                COUNT(*) FILTER (
                    WHERE {column} < 0
                ),

                COUNT(*) FILTER (
                    WHERE {column} IS NOT NULL
                    AND NOT isfinite({column})
                ),

                COUNT(*) FILTER (
                    WHERE {flag_column}
                ),

                COUNT(*) FILTER (
                    WHERE {flag_column}
                    AND (
                        {original_column} IS NOT NULL
                        OR {column} IS NULL
                    )
                ),

                MIN({column}),
                MAX({column}),
                AVG({column})

            FROM read_parquet(?)

        """, [str(input_path)]).fetchone()

        missing_percentage = (
            power_stats[0] / total_rows * 100
            if total_rows else 0
        )

        validation_errors += (
            power_stats[1]
            + power_stats[2]
            + power_stats[4]
        )

        print(f"\n---------- {column} ----------")

        print(f"Missing: {power_stats[0]:,}")
        print(f"Missing percentage: {missing_percentage:.4f}%")
        print(f"Negative values: {power_stats[1]:,}")
        print(f"Non-finite values: {power_stats[2]:,}")
        print(f"Interpolated: {power_stats[3]:,}")
        print(f"Invalid interpolation flags: {power_stats[4]:,}")

        print(f"Minimum: {power_stats[5]} W")
        print(f"Maximum: {power_stats[6]} W")
        print(f"Mean: {power_stats[7]} W")

    print("\n========== TIME GAP VALIDATION ==========")

    gaps = con.execute("""
        WITH intervals AS (
            SELECT
                Unix - LAG(Unix) OVER (
                    ORDER BY Unix
                ) AS gap
            FROM read_parquet(?)
        )

        SELECT
            MIN(gap),
            MAX(gap),
            AVG(gap),
            MEDIAN(gap),

            COUNT(*) FILTER (WHERE gap <= 0),

            COUNT(*) FILTER (
                WHERE gap BETWEEN 1 AND 15
            ),

            COUNT(*) FILTER (
                WHERE gap > 15 AND gap <= 60
            ),

            COUNT(*) FILTER (
                WHERE gap > 60 AND gap <= 300
            ),

            COUNT(*) FILTER (
                WHERE gap > 300 AND gap <= 3600
            ),

            COUNT(*) FILTER (
                WHERE gap > 3600 AND gap <= 86400
            ),

            COUNT(*) FILTER (
                WHERE gap > 86400
            )

        FROM intervals

    """, [str(input_path)]).fetchone()

    print(f"Minimum gap: {gaps[0]} seconds")
    print(f"Maximum gap: {gaps[1]} seconds")
    print(f"Mean gap: {gaps[2]} seconds")
    print(f"Median gap: {gaps[3]} seconds")

    print(f"Invalid gaps: {gaps[4]:,}")
    print(f"1-15 seconds: {gaps[5]:,}")
    print(f"16-60 seconds: {gaps[6]:,}")
    print(f"61-300 seconds: {gaps[7]:,}")
    print(f"301-3600 seconds: {gaps[8]:,}")
    print(f"3601-86400 seconds: {gaps[9]:,}")
    print(f">86400 seconds: {gaps[10]:,}")

    print("\n========== FINAL RESULT ==========")

    file_size = input_path.stat().st_size / (1024 ** 2)

    print(f"File size: {file_size:.2f} MB")

    passed = (
        total_rows > 0
        and total_rows == stats[1]
        and stats[2] == 0
        and validation_errors == 0
        and gaps[4] == 0
    )

    if passed:
        print("Structural validation: PASSED")
    else:
        print("Structural validation: FAILED")

    print(
        f"Execution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

    return passed

# 18. Interpolation accuracy test

def test_interpolation_accuracy(con, input_path):
    start = time.perf_counter()

    print("\n========== INTERPOLATION ACCURACY ==========")

    columns = ["Aggregate"] + [
        f"Appliance{i}" for i in range(1, 10)
    ]

    for column in columns:

        is_aggregate = column == "Aggregate"

        max_gap = (
            MAX_INTERPOLATION_GAP
            if is_aggregate
            else APPLIANCE_INTERPOLATION_GAP
        )

        max_power = (
            10000
            if is_aggregate
            else APPLIANCE_HIGH_POWER
        )

        original = f"{column}_original"

        reliable_condition = (
            f"{original} BETWEEN 0 AND {max_power}"
        )

        if not is_aggregate:
            reliable_condition += f"""
                AND NOT {column}_conflict_flag
                AND NOT {column}_invalid_flag
                AND NOT {column}_high_power_flag
            """

        state_condition = (
            "TRUE"
            if is_aggregate
            else """
                (
                    (prev_power = 0 AND next_power = 0)
                    OR
                    (prev_power > 0 AND next_power > 0)
                )
            """
        )

        stats = con.execute(f"""
            WITH normalized AS (
                SELECT
                    Unix,

                    CASE
                        WHEN {reliable_condition}
                        THEN CAST({original} AS DOUBLE)
                        ELSE NULL
                    END AS power

                FROM read_parquet(?)
            ),

            neighbors AS (
                SELECT
                    Unix,
                    power,

                    LAG(power) OVER (
                        ORDER BY Unix
                    ) AS prev_power,

                    LEAD(power) OVER (
                        ORDER BY Unix
                    ) AS next_power,

                    LAG(Unix) OVER (
                        ORDER BY Unix
                    ) AS prev_time,

                    LEAD(Unix) OVER (
                        ORDER BY Unix
                    ) AS next_time

                FROM normalized
            ),

            samples AS (
                SELECT
                    *,

                    CASE
                        WHEN prev_power IS NOT NULL
                        AND next_power IS NOT NULL
                        AND next_time - prev_time <= ?
                        AND next_time > prev_time
                        AND {state_condition}

                        THEN prev_power
                            + (next_power - prev_power)
                            * (Unix - prev_time)
                            / (next_time - prev_time)

                        ELSE NULL

                    END AS predicted

                FROM neighbors

                WHERE power IS NOT NULL
                AND hash(Unix) % 100 = 0
            ),

            errors AS (
                SELECT
                    power,
                    predicted,
                    predicted - power AS error
                FROM samples
            )

            SELECT
                COUNT(*),
                COUNT(predicted),

                AVG(ABS(error)),

                SQRT(AVG(error * error)),

                AVG(error),

                AVG(ABS(error)) FILTER (
                    WHERE power > 0
                ),

                COUNT(predicted) FILTER (
                    WHERE power > 0
                )

            FROM errors

        """, [
            str(input_path),
            max_gap
        ]).fetchone()

        recovery = (
            stats[1] / stats[0] * 100
            if stats[0] else 0
        )

        print(f"\n---------- {column} ----------")

        print(f"Test samples: {stats[0]:,}")
        print(f"Recovered samples: {stats[1]:,}")
        print(f"Recovery rate: {recovery:.2f}%")

        if stats[1] > 0:
            print(f"MAE: {stats[2]:.4f} W")
            print(f"RMSE: {stats[3]:.4f} W")
            print(f"Bias: {stats[4]:.4f} W")

        if stats[5] is not None:
            print(f"Active MAE: {stats[5]:.4f} W")

        print(f"Active recovered: {stats[6]:,}")

    print(
        f"\nExecution time: "
        f"{time.perf_counter() - start:.2f} seconds"
    )

# 6. Main pipeline

def main():
    start = time.perf_counter()

    houses = discover_houses()

    if TEST_MODE:
        selected_houses = {
            TEST_HOUSE: houses[TEST_HOUSE]
        }
    else:
        selected_houses = houses

    completed = 0
    skipped = 0
    failed = []

    print("========== CLEANING PIPELINE ==========")
    print(f"Test mode: {TEST_MODE}")
    print(f"Diagnostics: {RUN_DIAGNOSTICS}")
    print(f"Accuracy test: {RUN_ACCURACY_TEST}")
    print(f"Skip completed: {SKIP_COMPLETED_HOUSES}")
    print(f"Houses to process: {len(selected_houses)}")

    for house_id, files in selected_houses.items():

        house_start = time.perf_counter()

        complete_path = (
            CLEANED_DIR /
            f"House{house_id}_complete.parquet"
        )

        con = create_connection()

        try:

            # Check previously completed houses

            if SKIP_COMPLETED_HOUSES and complete_path.exists():

                if validate_complete_dataset(
                    con, complete_path
                ):

                    if RUN_ACCURACY_TEST:
                        test_interpolation_accuracy(
                            con, complete_path
                        )

                    print(f"\nHouse {house_id}: SKIPPED")
                    skipped += 1
                    continue

            # Remove duplicates

            cleaned_path = remove_duplicates(
                con, house_id, files
            )

            # Optional timestamp diagnostics

            if RUN_DIAGNOSTICS:
                analyze_timestamp_conflicts(
                    con, cleaned_path
                )

            # Resolve Aggregate conflicts

            resolved_path = resolve_timestamp_conflicts(
                con, house_id, cleaned_path
            )

            # Optional Aggregate diagnostics

            if RUN_DIAGNOSTICS:

                analyze_missing_values(
                    con, resolved_path
                )

                analyze_outliers(
                    con, resolved_path
                )

            # Aggregate interpolation

            final_path = interpolate_missing_values(
                con, house_id, resolved_path
            )

            validate_final_data(
                con, final_path
            )

            # Optional appliance diagnostics

            if RUN_DIAGNOSTICS:

                analyze_appliances(
                    con, cleaned_path
                )

                analyze_appliance_errors(
                    con, cleaned_path
                )

            # Resolve appliance conflicts

            appliance_paths = resolve_appliance_conflicts(
                con, house_id, cleaned_path
            )

            # Appliance interpolation

            final_appliance_paths = interpolate_appliances(
                con, house_id, appliance_paths
            )

            # Merge all columns

            complete_path = merge_house_data(
                con,
                house_id,
                final_path,
                final_appliance_paths
            )

            # Mandatory final validation

            if not validate_complete_dataset(
                con, complete_path
            ):
                raise RuntimeError(
                    f"House {house_id} validation failed"
                )

            # Optional accuracy test

            if RUN_ACCURACY_TEST:

                test_interpolation_accuracy(
                    con, complete_path
                )

            completed += 1

            print(f"\nHouse {house_id}: COMPLETED")

            print(
                f"House processing time: "
                f"{(time.perf_counter() - house_start) / 60:.2f} min"
            )

        except Exception as error:

            failed.append(house_id)

            print(f"\nHouse {house_id}: FAILED")
            print(f"Error: {error}")

        finally:
            con.close()

    # Final pipeline report

    print("\n========== PIPELINE SUMMARY ==========")

    print(f"Total houses: {len(selected_houses)}")
    print(f"Completed: {completed}")
    print(f"Skipped: {skipped}")
    print(f"Failed: {len(failed)}")

    print(f"Failed houses: {failed}")

    print(
        f"Total execution time: "
        f"{(time.perf_counter() - start) / 60:.2f} min"
    )

    if failed:
        raise RuntimeError(
            f"Processing failed for houses: {failed}"
        )

    print("\n========== COMPLETED ==========")

if __name__ == "__main__":
    main()