#!/usr/bin/env python3
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path("/opt/project")
BRONZE = str(ROOT / "data" / "lakehouse" / "bronze")
SILVER = str(ROOT / "data" / "lakehouse" / "silver")
GOLD = str(ROOT / "data" / "lakehouse" / "gold")
OUTPUT = ROOT / "data" / "outputs" / "metrics_report.txt"


def count_path(spark: SparkSession, path: str) -> int:
    return spark.read.parquet(path).count()


def main() -> None:
    spark = SparkSession.builder.appName("isaac-spark-maestria-report").getOrCreate()

    metrics = {
        "bronze_covid_rows": count_path(spark, f"{BRONZE}/covid"),
        "bronze_flights_rows": count_path(spark, f"{BRONZE}/flights"),
        "silver_covid_rows": count_path(spark, f"{SILVER}/covid"),
        "silver_flights_rows": count_path(spark, f"{SILVER}/flights"),
        "gold_covid_rows": count_path(spark, f"{GOLD}/covid_country_kpis"),
        "gold_routes_rows": count_path(spark, f"{GOLD}/flight_routes_kpis"),
    }

    top_country = (
        spark.read.parquet(f"{GOLD}/covid_country_kpis")
        .orderBy(F.desc("max_total_cases"))
        .select("location", "max_total_cases", "max_total_deaths")
        .limit(1)
        .collect()[0]
    )
    top_route = (
        spark.read.parquet(f"{GOLD}/flight_routes_kpis")
        .orderBy(F.desc("route_records"))
        .select("source_airport", "dest_airport", "route_records")
        .limit(1)
        .collect()[0]
    )

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", encoding="utf-8") as f:
        f.write("Spark Maestria Metrics Report\n")
        f.write("============================\n")
        for key, value in metrics.items():
            f.write(f"{key}: {value}\n")
        f.write(
            f"\nTop country by cases: {top_country['location']} ({int(top_country['max_total_cases'])} cases, {int(top_country['max_total_deaths'])} deaths)\n"
        )
        f.write(
            f"Top route by frequency: {top_route['source_airport']}->{top_route['dest_airport']} ({top_route['route_records']} records)\n"
        )

    print(f"[REPORT] Generated: {OUTPUT}")
    spark.stop()


if __name__ == "__main__":
    main()
