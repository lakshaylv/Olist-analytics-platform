from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, lit, coalesce
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

customer_schema = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_zip_code_prefix", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
])

seller_schema = StructType([
    StructField("seller_id", StringType()),
    StructField("seller_zip_code_prefix", StringType()),
    StructField("seller_city", StringType()),
    StructField("seller_state", StringType()),
])

product_schema = StructType([
    StructField("product_id", StringType()),
    StructField("product_category_name", StringType()),
    StructField("product_name_lenght", DoubleType()),
    StructField("product_description_lenght", DoubleType()),
    StructField("product_photos_qty", DoubleType()),
    StructField("product_weight_g", DoubleType()),
    StructField("product_length_cm", DoubleType()),
    StructField("product_height_cm", DoubleType()),
    StructField("product_width_cm", DoubleType()),
])

translation_schema = StructType([
    StructField("product_category_name", StringType()),
    StructField("product_category_name_english", StringType()),
])

spark = (
    SparkSession.builder
    .appName("Build Dimensions")
    .getOrCreate()
)

print("Building dim_customer...")
customers = (
    spark.read
    .schema(customer_schema)
    .option("header", "true")
    .csv("data/raw/olist_customers_dataset.csv")
)
dim_customer = customers.select(
    col("customer_id"),
    col("customer_unique_id"),
    col("customer_zip_code_prefix"),
    trim(lower(col("customer_city"))).alias("customer_city"),
    col("customer_state"),
)
dim_customer.write.mode("overwrite").parquet("data/curated/dim_customer")
print(f"  dim_customer: {dim_customer.count()} rows")

print("Building dim_seller...")
sellers = (
    spark.read
    .schema(seller_schema)
    .option("header", "true")
    .csv("data/raw/olist_sellers_dataset.csv")
)
dim_seller = sellers.select(
    col("seller_id"),
    col("seller_zip_code_prefix"),
    trim(lower(col("seller_city"))).alias("seller_city"),
    col("seller_state"),
)
dim_seller.write.mode("overwrite").parquet("data/curated/dim_seller")
print(f"  dim_seller: {dim_seller.count()} rows")

print("Building dim_product...")
products = (
    spark.read
    .schema(product_schema)
    .option("header", "true")
    .csv("data/raw/olist_products_dataset.csv")
)
translation = (
    spark.read
    .schema(translation_schema)
    .option("header", "true")
    .csv("data/raw/product_category_name_translation.csv")
)

joined = products.join(translation, on="product_category_name", how="left")
dim_product = joined.select(
    col("product_id"),
    coalesce(col("product_category_name"), lit("unknown")).alias("product_category_name"),
    coalesce(col("product_category_name_english"), lit("unknown")).alias("product_category_name_english"),
    col("product_weight_g"),
    col("product_length_cm"),
    col("product_height_cm"),
    col("product_width_cm"),
)
dim_product.write.mode("overwrite").parquet("data/curated/dim_product")
print(f"  dim_product: {dim_product.count()} rows")

spark.stop()
print("Done.")
