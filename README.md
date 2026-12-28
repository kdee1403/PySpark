# kdpyspark

> **Learning note:** YouTube videos and GitHub Copilot were used as learning
> resources and to assist with the documentation.

This repository is a hands-on exercise for learning PySpark. The notebooks
progress from Spark setup and core APIs to RDDs, DataFrames, file formats,
DataFrame transformations, and Spark SQL.

## Prerequisites

The notebooks are intended to run in VS Code with the Jupyter and Python
extensions installed.

1. Select the Python interpreter/kernel that will be used to run the notebooks
   (Python 3.13 was used for this setup).
2. Install the packages into that same environment:

   ```powershell
   python -m pip install pyspark "pandas<3" "pyarrow>=18"
   ```

   The working setup uses PySpark 4.3.0, pandas 2.3.3, and PyArrow 26.0.1.
   PySpark currently recommends pandas below version 3. PyArrow provides the
   Parquet engine used by the data-source notebook.
3. Open a notebook, select the same Python kernel, and run its cells from top
   to bottom. If packages are installed while a notebook is open, restart its
   kernel before rerunning the cells.

The first cells in several notebooks configure `PYSPARK_PYTHON` to use the
notebook's interpreter for Spark worker processes. The Spark SQL notebooks
also create the local `spark-warehouse` directory needed for Windows
execution.

## Learning path

Run the notebooks in this order:

| Notebook | What you practice |
| --- | --- |
| [00-PySpark-Get-Started.ipynb](00-PySpark-Get-Started.ipynb) | Install verification, create a `SparkSession`, create a DataFrame from in-memory data, and display results. |
| [01-Create-SparkContext.ipynb](01-Create-SparkContext.ipynb) | Create and stop a `SparkContext`, then access the context through a `SparkSession`. |
| [02-Create-SparkSession.ipynb](02-Create-SparkSession.ipynb) | Configure a `SparkSession`, including executor memory and shuffle partitions. |
| [03-PySpark-ReadCSV-Basics-Part1.ipynb](03-PySpark-ReadCSV-Basics-Part1.ipynb) | Read CSV data with pandas and Spark, inspect schemas, use headers, and preview rows. |
| [03A-PySpark-DataFrames-Part2.ipynb](03A-PySpark-DataFrames-Part2.ipynb) | Infer schemas, select columns, inspect types, summarize data, and add, drop, or rename columns. |
| [04-RDD-Operations.ipynb](04-RDD-Operations.ipynb) | Create RDDs and practice actions and transformations such as `collect`, `map`, `filter`, `reduceByKey`, and `sortBy`. |
| [05-DataFrame-Intro.ipynb](05-DataFrame-Intro.ipynb) | Implement word counting first with RDDs and then with DataFrame expressions. |
| [06-DataFrame-from-various-data-source.ipynb](06-DataFrame-from-various-data-source.ipynb) | Read CSV, single-line JSON, multi-line JSON, and Parquet; define explicit schemas; infer schemas; and write/read Parquet. |
| [07-DataFrame-Operations.ipynb](07-DataFrame-Operations.ipynb) | Select, filter, aggregate, join, sort, deduplicate, drop, rename, and calculate columns from stock data. |
| [08-Spark-SQL.ipynb](08-Spark-SQL.ipynb) | Register temporary views, query DataFrames with SQL, aggregate, use subqueries and joins, and rank rows with window functions. |
| [08A-Spark-SQL.ipynb](08A-Spark-SQL.ipynb) | A second Spark SQL exercise covering the same SQL, catalog, join, and window-function concepts. |
| [09-DataFrame-Window-Functions.ipynb](09-DataFrame-Window-Functions.ipynb) | Define date- and symbol-based windows; add row numbers, ranks, previous-row values with `lag`, and next-row values with `lead`. |

Each notebook is self-contained where practical. Run `spark.stop()` at the
end of a notebook before starting another one in the same kernel.

## Large CSV processing example

[10-process-large-csv.py](10-process-large-csv.py) generates synthetic weekly
sales data, uses Spark SQL to calculate annual and average weekly sales, then
writes a summary CSV and top/bottom 10 product rankings. It runs locally and
does not require an external database. By default it creates 100,000 products:

```powershell
python 10-process-large-csv.py
```

Pass `--rows` to choose a different positive row count, for example
`python 10-process-large-csv.py --rows 1000000`. Each run replaces the generated
input and report CSVs in `data/`.

## Db2 migration reference

See [Db2 Migration Options](Db2-Migration-Options-Comparison.md) for a
comparison of approaches to one-time, large-table migrations from Db2 for z/OS
to Amazon RDS for Db2, including the expected efficiency and PySpark's role.
The ranking is directional, not a measured benchmark.

## Data used in the exercises

The `data/` directory contains local input files so the exercises can run
without an external database or cloud account. The large-CSV example also
generates its input and report files there:

- `persons.csv` — people, age, gender, and salary data for CSV and SQL examples.
- `products.csv` — product data for explicit-schema and inferred-schema examples.
- `products_singleline.json` and `products_multiline.json` — JSON input examples.
- `products.parquet` — Parquet input/output example.
- `stocks.txt` — stock/product data for DataFrame operations.
- `stock_prices.csv` — sample stock prices for the window-functions notebook.
- `data.txt` — text used for word counting.
- `output.txt` — output produced and reread by the RDD exercise.
- `10-Inp-synthetic_weekly_sales.csv` and the two `10-Out-*.csv` files —
  synthetic input and reports generated by `10-process-large-csv.py`.

Relative paths such as `./data/persons.csv` assume the notebook is run with
the repository root as its working directory.