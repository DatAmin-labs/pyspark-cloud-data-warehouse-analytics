"""Minimal, testable data-warehouse pipeline extracted from the coursework notebook."""

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, functions as F


def create_spark_session(app_name: str = "warehouse-analytics") -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def _read_csv(spark: SparkSession, path: Path) -> DataFrame:
    if not path.is_file():
        raise FileNotFoundError(f"Missing required table: {path}")
    return spark.read.option("header", True).option("inferSchema", True).csv(str(path))


def load_core_tables(spark: SparkSession, data_dir: str | Path) -> dict[str, DataFrame]:
    root = Path(data_dir).expanduser().resolve()
    filenames = {
        "fact": "FactInternetSales.csv",
        "date": "DimDate.csv",
        "product": "DimProduct.csv",
        "subcategory": "DimProductSubcategory.csv",
        "category": "DimProductCategory.csv",
        "customer": "DimCustomer.csv",
        "geography": "DimGeography.csv",
        "promotion": "DimPromotion.csv",
    }
    return {name: _read_csv(spark, root / filename) for name, filename in filenames.items()}


def build_sales_core(tables: dict[str, DataFrame]) -> DataFrame:
    """Build a compact star view and recover dates missing from DimDate."""
    product = (
        tables["product"].alias("p")
        .join(
            tables["subcategory"].alias("s"),
            F.col("p.ProductSubcategoryKey") == F.col("s.ProductSubcategoryKey"),
            "left",
        )
        .join(
            tables["category"].alias("c"),
            F.col("s.ProductCategoryKey") == F.col("c.ProductCategoryKey"),
            "left",
        )
        .select(
            F.col("p.ProductKey").alias("product_key"),
            F.col("p.EnglishProductName").alias("product_name"),
            F.col("c.EnglishProductCategoryName").alias("category_name"),
        )
    )
    customer = tables["customer"].select(
        F.col("CustomerKey").alias("customer_key"),
        F.col("GeographyKey").alias("geography_key"),
        F.col("YearlyIncome").cast("double").alias("yearly_income"),
    )
    geography = tables["geography"].select(
        F.col("GeographyKey").alias("geography_key"),
        F.col("EnglishCountryRegionName").alias("country"),
    )
    promotion = tables["promotion"].select(
        F.col("PromotionKey").alias("promotion_key"),
        F.col("EnglishPromotionType").alias("promotion_type"),
        F.col("DiscountPct").cast("double").alias("discount_pct"),
    )
    date = tables["date"].select(
        F.col("DateKey").alias("date_key"),
        F.col("CalendarYear").alias("dimension_year"),
    )
    fact = tables["fact"].select(
        F.col("OrderDateKey").alias("order_date_key"),
        F.col("CustomerKey").alias("customer_key"),
        F.col("ProductKey").alias("product_key"),
        F.col("PromotionKey").alias("promotion_key"),
        F.col("SalesAmount").cast("double").alias("sales_amount"),
        F.col("OrderQuantity").cast("int").alias("order_qty"),
    )

    return (
        fact.join(date, fact.order_date_key == date.date_key, "left")
        .drop("date_key")
        .join(customer, "customer_key", "left")
        .join(geography, "geography_key", "left")
        .join(product, "product_key", "left")
        .join(promotion, "promotion_key", "left")
        .withColumn(
            "order_date",
            F.to_date(F.col("order_date_key").cast("string"), "yyyyMMdd"),
        )
        .withColumn("year", F.coalesce(F.col("dimension_year"), F.year("order_date")))
        .withColumn("month", F.month("order_date"))
        .withColumn("quarter", F.quarter("order_date"))
    )
