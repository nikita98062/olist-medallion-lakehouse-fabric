from pyspark.sql import functions as F
from spark_session import get_spark

spark = get_spark()


def save_gold(df, name):
    df = df.withColumn("gold_load_timestamp", F.current_timestamp())
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(name))
    print(f"{name}: {spark.table(name).count()} rows")


# ---------- DIM_CUSTOMER ----------
dim_customer = (spark.table("silver_customers")
    .select("customer_id", "customer_unique_id",
            F.col("customer_city").alias("city"),
            F.col("customer_state").alias("state"),
            F.col("customer_zip_code_prefix").alias("zip_code_prefix")))
save_gold(dim_customer, "dim_customer")

# ---------- DIM_SELLER ----------
dim_seller = (spark.table("silver_sellers")
    .select("seller_id",
            F.col("seller_city").alias("city"),
            F.col("seller_state").alias("state"),
            F.col("seller_zip_code_prefix").alias("zip_code_prefix")))
save_gold(dim_seller, "dim_seller")

# ---------- DIM_PRODUCT (with English category names) ----------
p = spark.table("silver_products").alias("p")
t = spark.table("silver_category_translation").alias("t")
dim_product = (p.join(t, F.col("p.product_category_name") == F.col("t.product_category_name"), "left")
    .select(
        F.col("p.product_id").alias("product_id"),
        F.col("p.product_category_name").alias("category_name_pt"),
        F.coalesce(F.col("t.product_category_name_english"),
                   F.col("p.product_category_name")).alias("category_name_en"),
        F.col("p.product_weight_g").alias("weight_g"),
        F.col("p.product_length_cm").alias("length_cm"),
        F.col("p.product_height_cm").alias("height_cm"),
        F.col("p.product_width_cm").alias("width_cm"),
        F.col("p.product_photos_qty").alias("photos_qty")))
save_gold(dim_product, "dim_product")

# ---------- DIM_DATE (full calendar for the years in the data) ----------
bounds = (spark.table("silver_orders")
          .agg(F.min(F.to_date("order_purchase_timestamp")).alias("mn"),
               F.max(F.to_date("order_purchase_timestamp")).alias("mx"))
          .collect()[0])

dim_date = (spark.sql(
        f"SELECT explode(sequence(to_date('{bounds['mn'].year}-01-01'), "
        f"to_date('{bounds['mx'].year}-12-31'), interval 1 day)) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend")))
save_gold(dim_date, "dim_date")

# ---------- FACT_ORDERS (grain: one row per order item) ----------
o = spark.table("silver_orders").alias("o")
i = spark.table("silver_order_items").alias("i")

# One review score per order (some orders have more than one review)
reviews = (spark.table("silver_order_reviews")
           .groupBy("order_id")
           .agg(F.round(F.avg("review_score"), 2).alias("review_score")))

fact_orders = (i.join(o, F.col("i.order_id") == F.col("o.order_id"), "inner")
    .join(reviews, F.col("i.order_id") == reviews["order_id"], "left")
    .select(
        F.col("i.order_id").alias("order_id"),
        F.col("i.order_item_id").alias("order_item_id"),
        F.col("o.customer_id").alias("customer_id"),
        F.col("i.product_id").alias("product_id"),
        F.col("i.seller_id").alias("seller_id"),
        F.date_format("o.order_purchase_timestamp", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("o.order_status").alias("order_status"),
        F.col("i.price").alias("price"),
        F.col("i.freight_value").alias("freight_value"),
        (F.col("i.price") + F.col("i.freight_value")).alias("total_item_value"),
        F.col("o.order_purchase_timestamp").alias("order_purchase_timestamp"),
        F.col("o.order_delivered_customer_date").alias("delivered_date"),
        F.col("o.order_estimated_delivery_date").alias("estimated_delivery_date"),
        F.datediff("o.order_delivered_customer_date", "o.order_purchase_timestamp").alias("delivery_days"),
        F.datediff("o.order_delivered_customer_date", "o.order_estimated_delivery_date").alias("delivery_delay_days"),
        (F.col("o.order_delivered_customer_date") > F.col("o.order_estimated_delivery_date")).alias("is_late"),
        reviews["review_score"].alias("review_score")))
save_gold(fact_orders, "fact_orders")

# ---------- BUSINESS TABLES ----------
fact = spark.table("fact_orders")
valid = fact.filter(~F.col("order_status").isin("canceled", "unavailable"))

# 1. Monthly revenue
monthly = (valid.join(spark.table("dim_date"), "date_key")
    .groupBy("year", "month", "month_name")
    .agg(F.sum("price").alias("revenue"),
         F.sum("freight_value").alias("freight"),
         F.countDistinct("order_id").alias("orders"),
         F.count("*").alias("items_sold"))
    .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
    .orderBy("year", "month"))
save_gold(monthly, "gold_monthly_revenue")

# 2. Top categories
categories = (valid.join(spark.table("dim_product"), "product_id")
    .groupBy("category_name_en")
    .agg(F.sum("price").alias("revenue"),
         F.countDistinct("order_id").alias("orders"),
         F.round(F.avg("review_score"), 2).alias("avg_review"))
    .orderBy(F.desc("revenue")))
save_gold(categories, "gold_top_categories")

# 3. Delivery performance by state
delivery = (fact.filter(F.col("order_status") == "delivered")
    .filter(F.col("delivery_days").isNotNull())
    .join(spark.table("dim_customer"), "customer_id")
    .groupBy("state")
    .agg(F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
         F.round(F.avg("delivery_delay_days"), 1).alias("avg_delay_days"),
         F.round(100 * F.avg(F.col("is_late").cast("int")), 1).alias("late_pct"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy(F.desc("avg_delivery_days")))
save_gold(delivery, "gold_delivery_by_state")

# ---------- VERIFY ----------
spark.table("gold_top_categories").show(10, truncate=False)
spark.table("gold_delivery_by_state").show(10, truncate=False)

# Orphan check: every fact row should match a dimension
f = spark.table("fact_orders")
print("Orphan customers:", f.join(spark.table("dim_customer"), "customer_id", "left_anti").count())
print("Orphan products :", f.join(spark.table("dim_product"), "product_id", "left_anti").count())
print("Orphan sellers  :", f.join(spark.table("dim_seller"), "seller_id", "left_anti").count())
print("Orphan dates    :", f.join(spark.table("dim_date"), "date_key", "left_anti").count())

spark.stop()