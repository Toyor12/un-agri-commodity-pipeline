import sys
print("Script started", flush=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
import os

RAW_DATA_PATH = "data/raw"
BRONZE_PATH = "data/bronze"

DATASETS = {
    "trade": "Trade_CropsLivestock_E_All_Data_(Normalized).csv",
    "production": "Production_Crops_Livestock_E_All_Data_(Normalized).csv",
    "prices": "Prices_E_All_Data_(Normalized).csv",
}

FAIRTRADE_ITEMS = [
    "Coffee, green",
    "Cocoa beans",
    "Bananas",
]

FAIRTRADE_COUNTRIES = [
    "Ghana", "Colombia", "Ethiopia", "Kenya",
    "Côte d'Ivoire", "Uganda", "Tanzania",
    "Honduras", "Peru", "Ecuador",
]


def create_spark_session():
    return (
        SparkSession.builder
        .appName("fairtrade-bronze-ingestion")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def ingest_dataset(spark, name, filename):
    filepath = os.path.join(RAW_DATA_PATH, filename)
    print(f"[CHECK] Looking for: {filepath}", flush=True)

    if not os.path.exists(filepath):
        print(f"[SKIP] {filename} not found.", flush=True)
        return None

    print(f"[READ] Reading {name}...", flush=True)

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("encoding", "iso-8859-1")
        .csv(filepath)
    )

    total = df.count()
    print(f"[INFO] {name}: {total} rows, {len(df.columns)} columns", flush=True)

    df_filtered = df.filter(
        (df["Item"].isin(FAIRTRADE_ITEMS)) &
        (df["Area"].isin(FAIRTRADE_COUNTRIES))
    )

    filtered_count = df_filtered.count()
    print(f"[INFO] {name} after filtering: {filtered_count} rows", flush=True)

    df_filtered = (
        df_filtered
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", lit(filename))
        .withColumn("_dataset", lit(name))
    )

    output_path = os.path.join(BRONZE_PATH, name)
    df_filtered.write.mode("overwrite").parquet(output_path)
    print(f"[DONE] {name} written to {output_path}", flush=True)

    return df_filtered


def run():
    print("Starting Spark session...", flush=True)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("=" * 50, flush=True)
    print("Fairtrade Bronze Ingestion", flush=True)
    print("=" * 50, flush=True)

    results = {}
    for name, filename in DATASETS.items():
        results[name] = ingest_dataset(spark, name, filename)

    print("\nIngestion complete.", flush=True)
    for name, df in results.items():
        if df:
            print(f"  {name}: done", flush=True)

    spark.stop()
    print("Spark stopped.", flush=True)


if __name__ == "__main__":
    run()