#!/usr/bin/env python3
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


ROOT = Path("/opt/project")
RAW_COVID = str(ROOT / "data" / "raw" / "covid" / "owid_covid_data.csv")
RAW_FLIGHTS = str(ROOT / "data" / "raw" / "flights" / "routes.dat")
BRONZE = str(ROOT / "data" / "lakehouse" / "bronze")
SILVER = str(ROOT / "data" / "lakehouse" / "silver")
GOLD = str(ROOT / "data" / "lakehouse" / "gold")


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("isaac-spark-maestria-batch")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def load_bronze(spark: SparkSession) -> None:
    covid_df = (
        spark.read.option("header", "true").option("inferSchema", "true").csv(RAW_COVID)
    )
    covid_df.write.mode("overwrite").parquet(f"{BRONZE}/covid")

    flights_schema = T.StructType(
        [
            T.StructField("airline", T.StringType(), True),
            T.StructField("airline_id", T.StringType(), True),
            T.StructField("source_airport", T.StringType(), True),
            T.StructField("source_airport_id", T.StringType(), True),
            T.StructField("dest_airport", T.StringType(), True),
            T.StructField("dest_airport_id", T.StringType(), True),
            T.StructField("codeshare", T.StringType(), True),
            T.StructField("stops", T.StringType(), True),
            T.StructField("equipment", T.StringType(), True),
        ]
    )
    flights_df = spark.read.schema(flights_schema).option("delimiter", ",").csv(RAW_FLIGHTS)
    flights_df.write.mode("overwrite").parquet(f"{BRONZE}/flights")


def build_silver(spark: SparkSession) -> None:
    covid = spark.read.parquet(f"{BRONZE}/covid")
    silver_covid = (
        covid.select(
            "location",
            "date",
            F.col("population").cast("double").alias("population"),
            F.col("total_cases").cast("double").alias("total_cases"),
            F.col("new_cases").cast("double").alias("new_cases"),
            F.col("total_deaths").cast("double").alias("total_deaths"),
            F.col("new_deaths").cast("double").alias("new_deaths"),
        )
        .where(F.col("location").isNotNull() & F.col("date").isNotNull())
        .withColumn("date", F.to_date("date"))
        .withColumn(
            "case_fatality_rate",
            F.when(F.col("total_cases") > 0, F.col("total_deaths") / F.col("total_cases")).otherwise(F.lit(0.0)),
        )
    )
    silver_covid.write.mode("overwrite").parquet(f"{SILVER}/covid")

    flights = spark.read.parquet(f"{BRONZE}/flights")
    silver_flights = (
        flights.where(F.col("source_airport").isNotNull() & F.col("dest_airport").isNotNull())
        .withColumn("stops", F.col("stops").cast("int"))
        .fillna({"stops": 0})
    )
    silver_flights.write.mode("overwrite").parquet(f"{SILVER}/flights")


def build_gold(spark: SparkSession) -> None:
    covid = spark.read.parquet(f"{SILVER}/covid")
    flights = spark.read.parquet(f"{SILVER}/flights")

    covid_gold = (
        covid.groupBy("location")
        .agg(
            F.max("date").alias("last_date"),
            F.max("total_cases").alias("max_total_cases"),
            F.max("total_deaths").alias("max_total_deaths"),
            F.avg("new_cases").alias("avg_new_cases"),
            F.max("case_fatality_rate").alias("peak_cfr"),
        )
        .orderBy(F.desc("max_total_cases"))
    )
    covid_gold.write.mode("overwrite").parquet(f"{GOLD}/covid_country_kpis")

    routes_gold = (
        flights.groupBy("source_airport", "dest_airport")
        .agg(F.count("*").alias("route_records"), F.avg("stops").alias("avg_stops"))
        .orderBy(F.desc("route_records"))
    )
    routes_gold.write.mode("overwrite").parquet(f"{GOLD}/flight_routes_kpis")


def main() -> None:
    spark = build_spark()
    load_bronze(spark)
    build_silver(spark)
    build_gold(spark)
    print("[PIPELINE] Completed bronze/silver/gold layers.")
    spark.stop()


if __name__ == "__main__":
    main()
