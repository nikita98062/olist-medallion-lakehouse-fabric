from pyspark.sql import functions as F
from spark_session import get_spark

spark = get_spark()

dq_rows = []  # data quality log

def log_dq(name, before, after, note=""):
    dq_rows.append((name, before, after, before - after, note))
    print(f"{name}: {before} -> {after} rows (removed {before - after})")

def save_silver(df, name):
    df = df.withColumn("silver_load_timestamp", F.current_timestamp())
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(name))


# ---------- CUSTOMERS ----------
b = spark.table("bronze_customers")
before = b.count()
s = (b.filter(F.col("customer_id").isNotNull())
      .dropDuplicates(["customer_id"])
      .withColumn("customer_city", F.initcap(F.trim("customer_city")))
      .withColumn("customer_state", F.upper(F.trim("customer_state")))
      .withColumn("customer_zip_code_prefix",
                  F.lpad(F.col("customer_zip_code_prefix"), 5, "0")))
save_silver(s, "silver_customers")
log_dq("silver_customers", before, spark.table("silver_customers").count())

# ---------- SELLERS ----------
b = spark.table("bronze_sellers")
before = b.count()
s = (b.filter(F.col("seller_id").isNotNull())
      .dropDuplicates(["seller_id"])
      .withColumn("seller_city", F.initcap(F.trim("seller_city")))
      .withColumn("seller_state", F.upper(F.trim("seller_state")))
      .withColumn("seller_zip_code_prefix",
                  F.lpad(F.col("seller_zip_code_prefix"), 5, "0")))
save_silver(s, "silver_sellers")
log_dq("silver_sellers", before, spark.table("silver_sellers").count())

# ---------- ORDERS ----------
b = spark.table("bronze_orders")
before = b.count()
s = (b.filter(F.col("order_id").isNotNull())
      .dropDuplicates(["order_id"])
      .withColumn("order_status", F.lower(F.trim("order_status"))))
for c in ["order_purchase_timestamp", "order_approved_at",
          "order_delivered_carrier_date", "order_delivered_customer_date",
          "order_estimated_delivery_date"]:
    s = s.withColumn(c, F.to_timestamp(c))
save_silver(s, "silver_orders")
log_dq("silver_orders", before, spark.table("silver_orders").count())

# ---------- ORDER ITEMS ----------
b = spark.table("bronze_order_items")
before = b.count()
s = (b.dropDuplicates(["order_id", "order_item_id"])
      .withColumn("order_item_id", F.col("order_item_id").cast("int"))
      .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
      .withColumn("price", F.col("price").cast("decimal(10,2)"))
      .withColumn("freight_value", F.col("freight_value").cast("decimal(10,2)"))
      .filter(F.col("price") >= 0))
save_silver(s, "silver_order_items")
log_dq("silver_order_items", before, spark.table("silver_order_items").count())

# ---------- PAYMENTS ----------
b = spark.table("bronze_order_payments")
before = b.count()
s = (b.dropDuplicates(["order_id", "payment_sequential"])
      .withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
      .withColumn("payment_installments", F.col("payment_installments").cast("int"))
      .withColumn("payment_value", F.col("payment_value").cast("decimal(10,2)"))
      .withColumn("payment_type", F.lower(F.trim("payment_type"))))
save_silver(s, "silver_order_payments")
log_dq("silver_order_payments", before, spark.table("silver_order_payments").count())

# ---------- REVIEWS ----------
b = spark.table("bronze_order_reviews")
before = b.count()
s = (b.withColumn("review_score", F.col("review_score").cast("int"))
      .filter(F.col("review_id").isNotNull() & F.col("order_id").isNotNull())
      .filter(F.col("review_score").between(1, 5))
      .dropDuplicates(["review_id", "order_id"])
      .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
      .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp")))
save_silver(s, "silver_order_reviews")
log_dq("silver_order_reviews", before, spark.table("silver_order_reviews").count(),
       "removed invalid scores and duplicates")

# ---------- PRODUCTS ----------
b = spark.table("bronze_products")
before = b.count()
s = (b.dropDuplicates(["product_id"])
      .withColumnRenamed("product_name_lenght", "product_name_length")
      .withColumnRenamed("product_description_lenght", "product_description_length")
      .withColumn("product_category_name",
                  F.coalesce(F.trim("product_category_name"), F.lit("unknown"))))
for c in ["product_name_length", "product_description_length", "product_photos_qty",
          "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
    s = s.withColumn(c, F.col(c).cast("int"))
save_silver(s, "silver_products")
log_dq("silver_products", before, spark.table("silver_products").count())

# ---------- CATEGORY TRANSLATION ----------
b = spark.table("bronze_category_translation")
before = b.count()
s = (b.dropDuplicates(["product_category_name"])
      .withColumn("product_category_name", F.trim("product_category_name"))
      .withColumn("product_category_name_english", F.trim("product_category_name_english")))
save_silver(s, "silver_category_translation")
log_dq("silver_category_translation", before, spark.table("silver_category_translation").count())

# ---------- GEOLOCATION ----------
b = spark.table("bronze_geolocation")
before = b.count()
s = (b.groupBy("geolocation_zip_code_prefix")
      .agg(F.avg(F.col("geolocation_lat").cast("double")).alias("geolocation_lat"),
           F.avg(F.col("geolocation_lng").cast("double")).alias("geolocation_lng"),
           F.first("geolocation_city").alias("geolocation_city"),
           F.first("geolocation_state").alias("geolocation_state"))
      .withColumn("geolocation_zip_code_prefix",
                  F.lpad(F.col("geolocation_zip_code_prefix"), 5, "0")))
save_silver(s, "silver_geolocation")
log_dq("silver_geolocation", before, spark.table("silver_geolocation").count(),
       "aggregated to 1 row per zip prefix")

# ---------- SAVE DATA QUALITY LOG ----------
dq_df = (spark.createDataFrame(
            dq_rows, ["table_name", "rows_before", "rows_after", "rows_removed", "note"])
         .withColumn("run_timestamp", F.current_timestamp()))

dq_df.write.format("delta").mode("append").saveAsTable("dq_log")
spark.table("dq_log").orderBy("table_name", "run_timestamp").show(50, truncate=False)

spark.sql("SHOW TABLES").show(100, truncate=False)

spark.stop()