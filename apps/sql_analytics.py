#!/usr/bin/env python3
from pathlib import Path

from pyspark.sql import SparkSession


ROOT = Path("/opt/project")
GOLD = str(ROOT / "data" / "lakehouse" / "gold")
OUTPUT = str(ROOT / "data" / "outputs" / "sql_results")


def main() -> None:
    spark = SparkSession.builder.appName("isaac-spark-maestria-sql").getOrCreate()

    spark.read.parquet(f"{GOLD}/covid_country_kpis").createOrReplaceTempView("covid_kpis")
    spark.read.parquet(f"{GOLD}/flight_routes_kpis").createOrReplaceTempView("routes_kpis")

    top_countries = spark.sql(
        """
        SELECT
            location,
            CAST(max_total_cases AS BIGINT) AS max_total_cases,
            ROUND(avg_new_cases, 2) AS avg_new_cases,
            ROUND(peak_cfr * 100, 2) AS peak_cfr_pct
        FROM covid_kpis
        ORDER BY max_total_cases DESC
        LIMIT 25
        """
    )

    top_routes = spark.sql(
        """
        SELECT
            source_airport,
            dest_airport,
            route_records,
            ROUND(avg_stops, 2) AS avg_stops
        FROM routes_kpis
        ORDER BY route_records DESC
        LIMIT 25
        """
    )

    top_countries.write.mode("overwrite").parquet(f"{OUTPUT}/top_countries")
    top_routes.write.mode("overwrite").parquet(f"{OUTPUT}/top_routes")

    print("[SQL] top_countries sample")
    top_countries.show(10, truncate=False)
    print("[SQL] top_routes sample")
    top_routes.show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
