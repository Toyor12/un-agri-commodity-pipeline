import sys
print("Gold transform started", flush=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, sum as spark_sum, max as spark_max,
    min as spark_min, round as spark_round,
    current_timestamp, lit, count, year
)

SILVER_PATH = "data/silver"
GOLD_PATH = "data/gold"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("fairtrade-gold-kpis")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def build_price_trends(spark):
    print("[BUILD] Price trends by commodity and country...", flush=True)
    df = spark.read.parquet(f"{SILVER_PATH}/prices")

    df_trends = (
        df
        .groupBy("country", "commodity", "year")
        .agg(
            spark_round(avg("price_usd"), 2).alias("avg_price_usd"),
            spark_round(spark_max("price_usd"), 2).alias("max_price_usd"),
            spark_round(spark_min("price_usd"), 2).alias("min_price_usd"),
            count("*").alias("record_count")
        )
        .orderBy("commodity", "country", "year")
        .withColumn("_created_at", current_timestamp())
        .withColumn("_table", lit("gold_price_trends"))
    )

    count_rows = df_trends.count()
    print(f"[INFO] Price trends: {count_rows} rows", flush=True)
    df_trends.write.mode("overwrite").parquet(f"{GOLD_PATH}/price_trends")
    print("[DONE] Price trends written to gold", flush=True)
    return df_trends


def build_export_volumes(spark):
    print("[BUILD] Export volumes by commodity and country...", flush=True)
    df = spark.read.parquet(f"{SILVER_PATH}/trade")

    df_exports = (
        df
       .filter(col("trade_flow").isin("Export quantity", "Export value"))
        .groupBy("country", "commodity", "year", "trade_flow", "unit")
        .agg(
            spark_round(spark_sum("value"), 2).alias("total_value"),
            spark_round(avg("value"), 2).alias("avg_value"),
            count("*").alias("record_count")
        )
        .orderBy("commodity", "country", "year")
        .withColumn("_created_at", current_timestamp())
        .withColumn("_table", lit("gold_export_volumes"))
    )

    count_rows = df_exports.count()
    print(f"[INFO] Export volumes: {count_rows} rows", flush=True)
    df_exports.write.mode("overwrite").parquet(f"{GOLD_PATH}/export_volumes")
    print("[DONE] Export volumes written to gold", flush=True)
    return df_exports


def build_production_summary(spark):
    print("[BUILD] Production summary by commodity and country...", flush=True)
    df = spark.read.parquet(f"{SILVER_PATH}/production")

    df_prod = (
        df
        .filter(col("measure") == "Production")
        .groupBy("country", "commodity", "year")
        .agg(
            spark_round(spark_sum("value"), 2).alias("total_production_tonnes"),
            spark_round(avg("value"), 2).alias("avg_production_tonnes"),
            count("*").alias("record_count")
        )
        .orderBy("commodity", "country", "year")
        .withColumn("_created_at", current_timestamp())
        .withColumn("_table", lit("gold_production_summary"))
    )

    count_rows = df_prod.count()
    print(f"[INFO] Production summary: {count_rows} rows", flush=True)
    df_prod.write.mode("overwrite").parquet(f"{GOLD_PATH}/production_summary")
    print("[DONE] Production summary written to gold", flush=True)
    return df_prod


def build_commodity_scorecard(spark):
    print("[BUILD] Commodity scorecard (master KPI table)...", flush=True)

    prices = spark.read.parquet(f"{SILVER_PATH}/prices")
    production = spark.read.parquet(f"{SILVER_PATH}/production")

    avg_prices = (
        prices
        .groupBy("country", "commodity", "year")
        .agg(spark_round(avg("price_usd"), 2).alias("avg_price_usd"))
    )

    avg_production = (
        production
        .filter(col("measure") == "Production")
        .groupBy("country", "commodity", "year")
        .agg(spark_round(avg("value"), 2).alias("avg_production_tonnes"))
    )

    scorecard = (
        avg_prices
        .join(avg_production, on=["country", "commodity", "year"], how="left")
        .orderBy("commodity", "country", "year")
        .withColumn("_created_at", current_timestamp())
        .withColumn("_table", lit("gold_commodity_scorecard"))
    )

    count_rows = scorecard.count()
    print(f"[INFO] Commodity scorecard: {count_rows} rows", flush=True)
    scorecard.write.mode("overwrite").parquet(f"{GOLD_PATH}/commodity_scorecard")
    print("[DONE] Commodity scorecard written to gold", flush=True)
    return scorecard


def run():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 50, flush=True)
    print("Fairtrade Gold KPI Layer", flush=True)
    print("=" * 50, flush=True)

    build_price_trends(spark)
    build_export_volumes(spark)
    build_production_summary(spark)
    build_commodity_scorecard(spark)

    print("\nGold layer complete.", flush=True)
    spark.stop()


if __name__ == "__main__":
    run()