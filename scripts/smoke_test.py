"""Fast end-to-end validation of the AdventureWorksDW PySpark core pipeline."""

from pathlib import Path
import sys
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from warehouse_analytics import build_sales_core, create_spark_session, load_core_tables  # noqa: E402


def main() -> None:
    spark = create_spark_session("portfolio-smoke-test")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        star = build_sales_core(load_core_tables(spark, ROOT / "data")).cache()
        summary = star.agg(
            F.count("*").alias("rows"),
            F.sum(F.col("dimension_year").isNotNull().cast("int")).alias("dimension_dates"),
            F.sum(F.col("year").isNotNull().cast("int")).alias("recovered_dates"),
            F.round(F.sum("sales_amount"), 2).alias("revenue"),
        ).first()
        assert summary.rows == 60_398
        assert summary.dimension_dates == 14
        assert summary.recovered_dates == 60_398
        assert summary.revenue == 29_358_677.22
        assert star.filter(F.col("category_name").isNull()).count() == 0
        print("PySpark warehouse smoke test passed")
        print(summary.asDict())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
