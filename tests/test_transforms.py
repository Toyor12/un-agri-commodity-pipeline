from pyspark.sql import Row
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)


FAIRTRADE_ITEMS = ["Coffee, green", "Cocoa beans", "Bananas"]
FAIRTRADE_COUNTRIES = [
    "Ghana", "Colombia", "Ethiopia", "Kenya",
    "Côte d'Ivoire", "Uganda", "Tanzania",
    "Honduras", "Peru", "Ecuador"
]


def test_spark_session(spark):
    assert spark is not None
    assert spark.version is not None


def test_bronze_filtering(spark):
    schema = StructType([
        StructField("Area", StringType(), True),
        StructField("Item", StringType(), True),
        StructField("Year", IntegerType(), True),
        StructField("Value", DoubleType(), True),
    ])

    data = [
        Row(Area="Ghana", Item="Coffee, green", Year=2020, Value=100.0),
        Row(Area="France", Item="Coffee, green", Year=2020, Value=200.0),
        Row(Area="Colombia", Item="Cocoa beans", Year=2020, Value=150.0),
        Row(Area="Germany", Item="Wheat", Year=2020, Value=300.0),
    ]

    df = spark.createDataFrame(data, schema)

    df_filtered = df.filter(
        (df["Item"].isin(FAIRTRADE_ITEMS)) &
        (df["Area"].isin(FAIRTRADE_COUNTRIES))
    )

    assert df_filtered.count() == 2
    countries = [r["Area"] for r in df_filtered.collect()]
    assert "Ghana" in countries
    assert "Colombia" in countries
    assert "France" not in countries
    assert "Germany" not in countries


def test_null_filtering(spark):
    schema = StructType([
        StructField("country", StringType(), True),
        StructField("commodity", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("value", DoubleType(), True),
    ])

    data = [
        Row(country="Ghana", commodity="Coffee", year=2020, value=100.0),
        Row(country="Ghana", commodity="Coffee", year=2021, value=None),
        Row(country="Colombia", commodity="Cocoa", year=2020, value=0.0),
        Row(country="Ethiopia", commodity="Coffee", year=2020, value=50.0),
    ]

    df = spark.createDataFrame(data, schema)
    df_clean = df.filter(
        col("value").isNotNull() & (col("value") > 0)
    )

    assert df_clean.count() == 2


def test_commodity_standardisation(spark):
    from pyspark.sql.functions import when

    schema = StructType([
        StructField("commodity", StringType(), True),
        StructField("value", DoubleType(), True),
    ])

    data = [
        Row(commodity="Coffee, green", value=100.0),
        Row(commodity="Cocoa beans", value=150.0),
        Row(commodity="Bananas", value=200.0),
    ]

    df = spark.createDataFrame(data, schema)
    df_standardised = df.withColumn(
        "commodity",
        when(col("commodity") == "Coffee, green", "Coffee")
        .when(col("commodity") == "Cocoa beans", "Cocoa")
        .otherwise(col("commodity"))
    )

    commodities = [r["commodity"] for r in df_standardised.collect()]
    assert "Coffee" in commodities
    assert "Cocoa" in commodities
    assert "Bananas" in commodities
    assert "Coffee, green" not in commodities
    assert "Cocoa beans" not in commodities


def test_year_range_filter(spark):
    schema = StructType([
        StructField("country", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("value", DoubleType(), True),
    ])

    data = [
        Row(country="Ghana", year=1995, value=100.0),
        Row(country="Ghana", year=2000, value=110.0),
        Row(country="Ghana", year=2015, value=130.0),
        Row(country="Ghana", year=2030, value=999.0),
    ]

    df = spark.createDataFrame(data, schema)
    df_filtered = df.filter(
        (col("year") >= 2000) & (col("year") <= 2025)
    )

    assert df_filtered.count() == 2
    years = [r["year"] for r in df_filtered.collect()]
    assert 1995 not in years
    assert 2030 not in years


def test_no_negative_values(spark):
    schema = StructType([
        StructField("country", StringType(), True),
        StructField("value", DoubleType(), True),
    ])

    data = [
        Row(country="Ghana", value=100.0),
        Row(country="Colombia", value=-50.0),
        Row(country="Ethiopia", value=200.0),
    ]

    df = spark.createDataFrame(data, schema)
    negative_count = df.filter(col("value") < 0).count()
    assert negative_count == 1

    df_clean = df.filter(col("value") >= 0)
    assert df_clean.count() == 2