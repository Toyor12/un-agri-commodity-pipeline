import sys
print("Silver transform started", flush=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, upper, when, round as spark_round,
    current_timestamp, lit, regexp_replace
)
from pyspark.sql.types import DoubleType, IntegerType

BRONZE_PATH = "data/bronze"
SILVER_PATH = "data/silver"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("fairtrade-silver-transform")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def clean_trade(spark):
    print("[READ] Loading bronze trade...", flush=True)
    df = spark.read.parquet(f"{BRONZE_PATH}/trade")

    df_clean = (
        df
        .select(
            trim(col("Area")).alias("country"),
            trim(col("Item")).alias("commodity"),
            trim(col("Element")).alias("trade_flow"),
            col("Year").cast(IntegerType()).alias("year"),
            col("Value").cast(DoubleType()).alias("value"),
            trim(col("Unit")).alias("unit"),
            col("_ingested_at"),
            col("_source_file")
        )
        .filter(col("year") >= 2000)
        .filter(col("value").isNotNull())
        .filter(col("value") > 0)
        .withColumn("commodity",
            when(col("commodity") == "Coffee, green", "Coffee")
            .when(col("commodity") == "Cocoa beans", "Cocoa")
            .otherwise(col("commodity"))
        )
        .withColumn("value", spark_round(col("value"), 2))
        .withColumn("_layer", lit("silver"))
        .withColumn("_transformed_at", current_timestamp())
    )

    count = df_clean.count()
    print(f"[INFO] Trade clean: {count} rows", flush=True)

    df_clean.write.mode("overwrite").parquet(f"{SILVER_PATH}/trade")
    print("[DONE] Trade written to silver", flush=True)
    return df_clean


def clean_production(spark):
    print("[READ] Loading bronze production...", flush=True)
    df = spark.read.parquet(f"{BRONZE_PATH}/production")

    df_clean = (
        df
        .select(
            trim(col("Area")).alias("country"),
            trim(col("Item")).alias("commodity"),
            trim(col("Element")).alias("measure"),
            col("Year").cast(IntegerType()).alias("year"),
            col("Value").cast(DoubleType()).alias("value"),
            trim(col("Unit")).alias("unit"),
            col("_ingested_at"),
            col("_source_file")
        )
        .filter(col("year") >= 2000)
        .filter(col("value").isNotNull())
        .filter(col("value") > 0)
        .withColumn("commodity",
            when(col("commodity") == "Coffee, green", "Coffee")
            .when(col("commodity") == "Cocoa beans", "Cocoa")
            .otherwise(col("commodity"))
        )
        .withColumn("value", spark_round(col("value"), 2))
        .withColumn("_layer", lit("silver"))
        .withColumn("_transformed_at", current_timestamp())
    )

    count = df_clean.count()
    print(f"[INFO] Production clean: {count} rows", flush=True)

    df_clean.write.mode("overwrite").parquet(f"{SILVER_PATH}/production")
    print("[DONE] Production written to silver", flush=True)
    return df_clean


def clean_prices(spark):
    print("[READ] Loading bronze prices...", flush=True)
    df = spark.read.parquet(f"{BRONZE_PATH}/prices")

    df_clean = (
        df
        .select(
            trim(col("Area")).alias("country"),
            trim(col("Item")).alias("commodity"),
            trim(col("Element")).alias("price_type"),
            col("Year").cast(IntegerType()).alias("year"),
            col("Value").cast(DoubleType()).alias("price_usd"),
            trim(col("Unit")).alias("unit"),
            col("_ingested_at"),
            col("_source_file")
        )
        .filter(col("year") >= 2000)
        .filter(col("price_usd").isNotNull())
        .filter(col("price_usd") > 0)
        .withColumn("commodity",
            when(col("commodity") == "Coffee, green", "Coffee")
            .when(col("commodity") == "Cocoa beans", "Cocoa")
            .otherwise(col("commodity"))
        )
        .withColumn("price_usd", spark_round(col("price_usd"), 2))
        .withColumn("_layer", lit("silver"))
        .withColumn("_transformed_at", current_timestamp())
    )

    count = df_clean.count()
    print(f"[INFO] Prices clean: {count} rows", flush=True)

    df_clean.write.mode("overwrite").parquet(f"{SILVER_PATH}/prices")
    print("[DONE] Prices written to silver", flush=True)
    return df_clean


def run():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 50, flush=True)
    print("Fairtrade Silver Transform", flush=True)
    print("=" * 50, flush=True)

    clean_trade(spark)
    clean_production(spark)
    clean_prices(spark)

    print("\nSilver transform complete.", flush=True)
    spark.stop()


if __name__ == "__main__":
    run()