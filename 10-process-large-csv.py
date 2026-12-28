"""Calculate annual product sales and identify the highest and lowest sellers.

Run: python 10-process-large-csv.py
Use --rows 1000000 to generate one million products instead of 100,000.
Each run replaces all three CSV files in the data folder beside this script:

1. 10-Inp-synthetic_weekly_sales.csv: one product ID and 52 weekly counts (53 columns).
2. 10-Out-synthetic_sales_summary.csv: all input columns plus annual units and average
   weekly units (55 columns). One input row produces one summary row.
3. 10-Out-synthetic_product_rankings.csv: up to 10 products per group, highest first
   in the top group and lowest first in the bottom group.

Python generates the sample and writes the files. Spark SQL calculates sales
and ranks products using temporary views, so no external database is needed.
"""

import argparse
import csv
from pathlib import Path
from random import Random

from pyspark.sql import SparkSession


DATA = Path(__file__).resolve().parent / "data"
INPUT = DATA / "10-Inp-synthetic_weekly_sales.csv"
OUTPUT = DATA / "10-Out-synthetic_sales_summary.csv"
RANKINGS = DATA / "10-Out-synthetic_product_rankings.csv"
# Reuse week_01 through week_52 in the CSV header, schema and SQL expression
# so the calculation uses exactly the columns generated for each product.
WEEKS = [f"week_{week:02d}" for week in range(1, 53)]


def generate_input(rows: int) -> None:
    """Generate `rows` products without holding the entire sample in memory.

    For product 1, the format specifier 08d pads the number to eight digits,
    giving P00000001. Each weekly count is an integer from 0 through 999.
    The * operator expands those counts into separate fields in the CSV row.
    """
    # A fixed seed makes the sales figures reproducible across runs.
    rng = Random(42)
    DATA.mkdir(exist_ok=True)
    with INPUT.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["product_id", *WEEKS])
        for product in range(1, rows + 1):
            writer.writerow([f"P{product:08d}", *(rng.randrange(1000) for _ in WEEKS)])


def process_sales(spark: SparkSession) -> None:
    """Read the generated CSV using the supplied Spark session and write two reports.

    Each product appears once. For example, a product selling 20 units in
    week 1, 32 in week 2 and zero in the other 50 weeks has annual_units = 52
    and avg_weekly_units = 1.00. Weeks with zero sales count in the average.

    The rankings query the summary view, not the summary CSV. A view names
    a query rather than storing its results, so Spark can recompute the totals
    for each report. Both views disappear when the Spark session ends.
    """
    # An explicit schema avoids a separate pass over the CSV to infer types.
    # With header=True, enforceSchema=False checks header names by position
    # against the schema. FAILFAST stops the read if Spark finds a malformed row.
    schema = "product_id STRING, " + ", ".join(f"{week} INT" for week in WEEKS)
    sales = spark.read.csv(
        str(INPUT), header=True, schema=schema, enforceSchema=False, mode="FAILFAST"
    )
    # Temporary views let SQL query DataFrames by name within this Spark session.
    sales.createOrReplaceTempView("weekly_sales")
    # Python builds "week_01 + week_02 + ... + week_52" before Spark sees the SQL.
    # This adds columns within one product row. SUM(week_01) would instead add
    # the first week's sales across products. The WITH clause names the intermediate
    # result "totals" so the outer SELECT can reuse annual_units for the average.
    summary = spark.sql(f"""
        WITH totals AS (
            SELECT *, {" + ".join(WEEKS)} AS annual_units
            FROM weekly_sales
        )
        SELECT *, ROUND(annual_units / {len(WEEKS)}, 2) AS avg_weekly_units
        FROM totals
    """)
    summary.createOrReplaceTempView("sales_summary")

    # Spark plans the SELECT above but computes rows when an action requests them.
    # toLocalIterator() brings one partition at a time to the Python driver.
    # This produces one local file without collecting the full summary in memory.
    with OUTPUT.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(summary.columns)
        writer.writerows(summary.toLocalIterator())

    with RANKINGS.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["group", "rank", "product_id", "annual_units", "avg_weekly_units"])
        # DESC puts the largest totals first; ASC puts the smallest first.
        # Product ID breaks ties consistently, including at the tenth position.
        # The two queries are independent, so groups can overlap with fewer than
        # 20 products or when many products have the same total.
        for group, direction in [("Top 10", "DESC"), ("Bottom 10", "ASC")]:
            products = spark.sql(f"""
                SELECT product_id, annual_units, avg_weekly_units
                FROM sales_summary
                ORDER BY annual_units {direction}, product_id ASC
                LIMIT 10
            """)
            # LIMIT bounds collect() to 10 rows. Restart ranks at 1 for each group.
            for rank, product in enumerate(products.collect(), start=1):
                writer.writerow([group, rank, *product])


if __name__ == "__main__":
    # Run the pipeline only when launched as a script. Importing these functions
    # from a notebook does not start Spark or overwrite the sample files.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")

    generate_input(args.rows)
    # local[2] runs Spark on this machine with two worker threads. The 8 MB
    # setting controls how Spark splits file reads, not the size of output files
    # or the amount of memory needed for the decoded rows.
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("WeeklySales")
        .config("spark.sql.files.maxPartitionBytes", "8m")
        .getOrCreate()
    )
    try:
        process_sales(spark)
        print(f"Input: {INPUT}\nOutput: {OUTPUT}\nRankings: {RANKINGS}")
    finally:
        # Release Spark resources even if a query or file write fails.
        spark.stop()
