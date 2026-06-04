import sys
import time
from pyspark.sql import SparkSession

if len(sys.argv) != 2:
    print("Usage: python src/explore_dataset.py <csv_path>")
    sys.exit(1)

t_start = time.time()

t0 = time.time()
spark = (
    SparkSession.builder
    .appName("Explore Dataset")
    .getOrCreate()
)
print(f"[{time.time() - t0:.2f}s] SparkSession created")

t0 = time.time()
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(sys.argv[1])
)
print(f"[{time.time() - t0:.2f}s] CSV read into DataFrame")

t0 = time.time()
print(f"Number of columns: {len(df.columns)}")
print(f"Column names: {df.columns}")
print("\nSchema:")
df.printSchema()
print(f"[{time.time() - t0:.2f}s] Schema & column info printed")

t0 = time.time()
print("\nFirst 5 rows:")
df.show(5, truncate=False)
print(f"[{time.time() - t0:.2f}s] First 5 rows printed")

t0 = time.time()
print(f"\nRow count: {df.count()}")
print(f"[{time.time() - t0:.2f}s] Row count computed")

spark.stop()
print(f"[{time.time() - t_start:.2f}s] Total script time")
