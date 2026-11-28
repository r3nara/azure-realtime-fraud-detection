
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


# =========================================================
# PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

GOLD_PATH = PROJECT_ROOT / "data" / "output" / "gold"
POWERBI_PATH = PROJECT_ROOT / "data" / "output" / "powerbi"


# =========================================================
# GOLD TABLES
# =========================================================

GOLD_TABLES = [
    "customer_transaction_summary",
    "merchant_transaction_summary",
    "daily_transaction_metrics",
    "customer_fraud_risk_summary",
    "daily_fraud_metrics",
    "fraud_rule_distribution",
]


# =========================================================
# SPARK SESSION
# =========================================================

def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("Export-Gold-For-PowerBI")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark


# =========================================================
# EXPORT GOLD TABLES
# =========================================================

def export_gold_tables(spark):

    POWERBI_PATH.mkdir(
        parents=True,
        exist_ok=True
    )

    print("\nStarting Gold-to-Power-BI export...")

    for table_name in GOLD_TABLES:

        source_path = GOLD_PATH / table_name
        output_path = POWERBI_PATH / table_name

        print(f"\nExporting: {table_name}")

        if not source_path.exists():
            raise FileNotFoundError(
                f"Gold table not found: {source_path}"
            )

        df = (
            spark.read
            .format("delta")
            .load(str(source_path))
        )

        record_count = df.count()

        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
            .csv(str(output_path))
        )

        print(f"Records exported: {record_count}")
        print(f"Output directory: {output_path}")

    print("\nAll six Gold tables exported successfully.")
    print(f"Power BI export location: {POWERBI_PATH}")


# =========================================================
# MAIN
# =========================================================

def main():

    spark = create_spark_session()

    try:
        export_gold_tables(spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
