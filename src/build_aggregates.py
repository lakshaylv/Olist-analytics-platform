from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, count, countDistinct

spark = (
    SparkSession.builder
    .appName("Build Aggregates")
    .getOrCreate()
)

print("Reading fact_order_items...")
fact = spark.read.parquet("data/curated/fact_order_items")

print("Reading dim_product...")
dim_product = spark.read.parquet("data/curated/dim_product")

print("Building seller_performance_summary...")
seller_summary = fact.groupBy("seller_id").agg(
    sum("item_revenue").alias("total_revenue"),
    count("*").alias("total_items_sold"),
    countDistinct("order_id").alias("distinct_orders"),
    avg("fulfillment_days").alias("avg_fulfillment_days"),
)
seller_summary.write.mode("overwrite").parquet("data/processed/seller_performance_summary")
print(f"  seller_performance_summary: {seller_summary.count()} rows")

print("Building product_performance_summary...")
product_summary = fact.groupBy("product_id").agg(
    sum("item_revenue").alias("total_revenue"),
    count("*").alias("units_sold"),
    countDistinct("order_id").alias("distinct_orders"),
    avg("price").alias("avg_price"),
)
product_summary.write.mode("overwrite").parquet("data/processed/product_performance_summary")
print(f"  product_performance_summary: {product_summary.count()} rows")

print("Building category_performance_summary...")
joined = fact.join(dim_product, on="product_id", how="inner")
category_summary = joined.groupBy("product_category_name_english").agg(
    sum("item_revenue").alias("total_revenue"),
    count("*").alias("units_sold"),
    countDistinct("product_id").alias("distinct_products"),
    countDistinct("order_id").alias("distinct_orders"),
)
category_summary.write.mode("overwrite").parquet("data/processed/category_performance_summary")
print(f"  category_performance_summary: {category_summary.count()} rows")

spark.stop()
print("Done.")
