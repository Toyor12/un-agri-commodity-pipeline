import sys
print("Quality checks started", flush=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan, round as spark_round

SILVER_PATH = "data/silver"
GOLD_PATH = "data/gold"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("fairtrade-quality-checks")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def check_nulls(df, table_name, key_columns):
    print(f"\n[CHECK] Null check: {table_name}", flush=True)
    total = df.count()
    passed = True

    for col_name in key_columns:
        null_count = df.filter(col(col_name).isNull()).count()
        pct = round((null_count / total) * 100, 2) if total > 0 else 0
        status = "PASS" if null_count == 0 else "WARN"
        if null_count > 0:
            passed = False
        print(f"  [{status}] {col_name}: {null_count} nulls ({pct}%)", flush=True)

    return passed


def check_duplicates(df, table_name, key_columns):
    print(f"\n[CHECK] Duplicate check: {table_name}", flush=True)
    total = df.count()
    distinct = df.select(key_columns).distinct().count()
    duplicates = total - distinct
    status = "PASS" if duplicates == 0 else "WARN"
    print(f"  [{status}] {duplicates} duplicate key combinations found", flush=True)
    return duplicates == 0


def check_value_ranges(df, table_name, value_col, min_val=0):
    print(f"\n[CHECK] Value range check: {table_name}.{value_col}", flush=True)
    total = df.count()
    invalid = df.filter(col(value_col) < min_val).count()
    status = "PASS" if invalid == 0 else "FAIL"
    print(f"  [{status}] {invalid} rows with {value_col} < {min_val}", flush=True)
    return invalid == 0


def check_year_range(df, table_name, min_year=2000, max_year=2025):
    print(f"\n[CHECK] Year range check: {table_name}", flush=True)
    out_of_range = df.filter(
        (col("year") < min_year) | (col("year") > max_year)
    ).count()
    status = "PASS" if out_of_range == 0 else "WARN"
    print(f"  [{status}] {out_of_range} rows outside {min_year}-{max_year}", flush=True)
    return out_of_range == 0


def check_expected_commodities(df, table_name):
    print(f"\n[CHECK] Commodity coverage: {table_name}", flush=True)
    expected = {"Coffee", "Cocoa", "Bananas"}
    found = {row["commodity"] for row in df.select("commodity").distinct().collect()}
    missing = expected - found
    status = "PASS" if not missing else "WARN"
    print(f"  [{status}] Expected: {expected}", flush=True)
    print(f"  [{status}] Found:    {found}", flush=True)
    if missing:
        print(f"  [WARN] Missing commodities: {missing}", flush=True)
    return not missing


def run():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 50, flush=True)
    print("Fairtrade Data Quality Checks", flush=True)
    print("=" * 50, flush=True)

    results = []

    prices = spark.read.parquet(f"{SILVER_PATH}/prices")
    results.append(check_nulls(prices, "silver.prices",
        ["country", "commodity", "year", "price_usd"]))
    results.append(check_value_ranges(prices, "silver.prices", "price_usd"))
    results.append(check_year_range(prices, "silver.prices"))
    results.append(check_expected_commodities(prices, "silver.prices"))

    trade = spark.read.parquet(f"{SILVER_PATH}/trade")
    results.append(check_nulls(trade, "silver.trade",
        ["country", "commodity", "year", "value"]))
    results.append(check_value_ranges(trade, "silver.trade", "value"))
    results.append(check_year_range(trade, "silver.trade"))

    production = spark.read.parquet(f"{SILVER_PATH}/production")
    results.append(check_nulls(production, "silver.production",
        ["country", "commodity", "year", "value"]))
    results.append(check_value_ranges(production, "silver.production", "value"))
    results.append(check_year_range(production, "silver.production"))

    scorecard = spark.read.parquet(f"{GOLD_PATH}/commodity_scorecard")
    results.append(check_nulls(scorecard, "gold.commodity_scorecard",
        ["country", "commodity", "year", "avg_price_usd"]))
    results.append(check_duplicates(scorecard, "gold.commodity_scorecard",
        ["country", "commodity", "year"]))

    print("\n" + "=" * 50, flush=True)
    passed = sum(results)
    total = len(results)
    print(f"Quality summary: {passed}/{total} checks passed", flush=True)
    if passed == total:
        print("ALL CHECKS PASSED", flush=True)
    else:
        print(f"WARNING: {total - passed} checks need attention", flush=True)
    print("=" * 50, flush=True)

    spark.stop()


if __name__ == "__main__":
    run()