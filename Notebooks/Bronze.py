from pyspark.sql import functions as F
from spark_session import get_spark

spark = get_spark()

# Local path to the 9 CSV files (run the script from the project root)
base = "data/raw"

# CSV file name -> Bronze table name
tables = {
    "olist_customers_dataset.csv": "bronze_customers",
    "olist_geolocation_dataset.csv": "bronze_geolocation",
    "olist_order_items_dataset.csv": "bronze_order_items",
    "olist_order_payments_dataset.csv": "bronze_order_payments",
    "olist_order_reviews_dataset.csv": "bronze_order_reviews",
    "olist_orders_dataset.csv": "bronze_orders",
    "olist_products_dataset.csv": "bronze_products",
    "olist_sellers_dataset.csv": "bronze_sellers",
    "product_category_name_translation.csv": "bronze_category_translation",
}

summary = []

for file_name, table_name in tables.items():
    # Read everything as strings. No cleaning in Bronze.
    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)   # reviews have line breaks inside text
        .option("quote", '"')
        .option("escape", '"')
        .csv(f"{base}/{file_name}")
    )

    # Add audit columns
    df = (
        df.withColumn("ingestion_timestamp", F.current_timestamp())
          .withColumn("source_file", F.lit(file_name))
    )

    # Write as Delta table
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    row_count = spark.table(table_name).count()
    summary.append((table_name, row_count))
    print(f"{table_name}: {row_count} rows")

summary_df = spark.createDataFrame(summary, ["table_name", "row_count"])
summary_df.show(truncate=False)
print("Total rows:", summary_df.agg(F.sum("row_count")).collect()[0][0])

spark.stop()