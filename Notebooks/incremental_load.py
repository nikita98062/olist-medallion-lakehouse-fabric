from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from spark_session import get_spark

spark = get_spark()

# ---------- Watermark table and helpers ----------
spark.sql("""
CREATE TABLE IF NOT EXISTS pipeline_watermark (
    table_name STRING,
    last_processed_ts TIMESTAMP,
    updated_at TIMESTAMP
) USING DELTA
""")


def get_watermark(table_name):
    row = (spark.table("pipeline_watermark")
           .filter(F.col("table_name") == table_name)
           .select("last_processed_ts").collect())
    # First run: no watermark yet, so process everything
    return row[0][0] if row else None


def set_watermark(table_name, ts):
    spark.sql(f"DELETE FROM pipeline_watermark WHERE table_name = '{table_name}'")
    (spark.createDataFrame([(table_name, ts)],
                           "table_name STRING, last_processed_ts TIMESTAMP")
          .withColumn("updated_at", F.current_timestamp())
          .write.format("delta").mode("append").saveAsTable("pipeline_watermark"))


# ---------- Incremental load for orders ----------
def incremental_orders():
    wm = get_watermark("orders")
    src = spark.table("bronze_orders")

    # 1. Read only new rows
    new = src.filter(F.col("ingestion_timestamp") > F.lit(wm)) if wm else src
    new_count = new.count()
    print(f"Watermark: {wm} | new rows: {new_count}")
    if new_count == 0:
        print("Nothing to process.")
        return

    # 2. Clean (same rules as Silver)
    clean = (new.filter(F.col("order_id").isNotNull())
                .withColumn("order_status", F.lower(F.trim("order_status"))))
    for c in ["order_purchase_timestamp", "order_approved_at",
              "order_delivered_carrier_date", "order_delivered_customer_date",
              "order_estimated_delivery_date"]:
        clean = clean.withColumn(c, F.to_timestamp(c))

    # Keep the latest version if the batch has several rows for the same order
    w = Window.partitionBy("order_id").orderBy(F.col("ingestion_timestamp").desc())
    clean = (clean.withColumn("rn", F.row_number().over(w))
                  .filter("rn = 1").drop("rn")
                  .withColumn("silver_load_timestamp", F.current_timestamp()))

    # 3. MERGE: update if the order exists, insert if it is new
    target = DeltaTable.forName(spark, "silver_orders")
    (target.alias("t")
        .merge(clean.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

    # 4. Move the watermark forward
    new_wm = new.agg(F.max("ingestion_timestamp")).collect()[0][0]
    set_watermark("orders", new_wm)
    print(f"Done. New watermark: {new_wm}")


# ---------- Run 1: catch up with everything already in Bronze ----------
print("=== Run 1 ===")
incremental_orders()

# ---------- Run 2: nothing new, so nothing should happen ----------
print("\n=== Run 2 (should say: Nothing to process) ===")
incremental_orders()

# ---------- Simulate new data: 1 update and 1 insert ----------
print("\n=== Simulating new data ===")
sample = spark.table("bronze_orders").limit(2).collect()

changed = sample[0].asDict()
original_status = changed["order_status"]
changed_id = changed["order_id"]
changed["order_status"] = "test_status"          # an UPDATE to an existing order

brand_new = sample[1].asDict()
brand_new["order_id"] = "test_order_0001"        # an INSERT of a new order

new_rows = (spark.createDataFrame([changed, brand_new],
                                  schema=spark.table("bronze_orders").schema)
            .withColumn("ingestion_timestamp", F.current_timestamp()))
new_rows.write.format("delta").mode("append").saveAsTable("bronze_orders")

print("Before:", spark.table("silver_orders").count())
incremental_orders()
print("After :", spark.table("silver_orders").count())   # should be +1

spark.table("silver_orders").filter(
    F.col("order_id").isin(changed_id, "test_order_0001")
).select("order_id", "order_status").show(truncate=False)

# ---------- Delta history (take a screenshot of this for your README) ----------
spark.sql("DESCRIBE HISTORY silver_orders").select(
    "version", "timestamp", "operation", "operationMetrics").show(truncate=False)

# ---------- Clean up the test data ----------
print("=== Cleaning up ===")
# Bronze: remove both test rows
spark.sql("DELETE FROM bronze_orders WHERE order_id = 'test_order_0001'")
spark.sql(f"DELETE FROM bronze_orders WHERE order_id = '{changed_id}' "
          f"AND order_status = 'test_status'")
# Silver: remove the inserted row and restore the changed order
spark.sql("DELETE FROM silver_orders WHERE order_id = 'test_order_0001'")
spark.sql(f"UPDATE silver_orders SET order_status = lower(trim('{original_status}')) "
          f"WHERE order_id = '{changed_id}'")

print("Silver rows after cleanup:", spark.table("silver_orders").count())  # back to 99441

spark.stop()