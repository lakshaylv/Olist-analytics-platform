from pyspark.sql import SparkSession
from pyspark.sql.functions import col, datediff

spark = (
    SparkSession.builder
    .appName("Build Fact Order Items")
    .getOrCreate()
)

print("Reading source datasets...")
items = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("data/raw/olist_order_items_dataset.csv")
)
orders = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("data/raw/olist_orders_dataset.csv")
)

print("Joining datasets...")
joined = items.join(orders, on="order_id", how="inner")

df = joined.select(
    col("order_id"),
    col("order_item_id"),
    col("product_id"),
    col("seller_id"),
    col("shipping_limit_date"),
    col("price"),
    col("freight_value"),
    col("customer_id"),
    col("order_status"),
    col("order_purchase_timestamp"),
    col("order_approved_at"),
    col("order_delivered_carrier_date"),
    col("order_delivered_customer_date"),
    col("order_estimated_delivery_date"),
    (col("price") + col("freight_value")).alias("item_revenue"),
    datediff("order_delivered_customer_date", "order_purchase_timestamp").alias("customer_wait_days"),
    datediff("order_delivered_customer_date", "order_approved_at").alias("fulfillment_days"),
    datediff("order_delivered_customer_date", "order_estimated_delivery_date").alias("delivery_delay_days"),
)

row_count = df.count()
print(f"Fact table row count: {row_count}")

print("Writing parquet...")
df.write.mode("overwrite").parquet("data/curated/fact_order_items")

spark.stop()
print("Done.")
