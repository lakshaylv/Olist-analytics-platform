import sys
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, min, max, countDistinct

if len(sys.argv) != 2:
    print("Usage: python src/quality_check_all.py <raw_data_dir>")
    sys.exit(1)

data_dir = sys.argv[1]

spark = (
    SparkSession.builder
    .appName("Quality Check All Datasets")
    .getOrCreate()
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.adaptive.enabled", "false")

t_start = time.time()

csv_files = sorted([f for f in os.listdir(data_dir) if f.endswith(".csv")])

for fname in csv_files:
    path = os.path.join(data_dir, fname)
    print(f"\n{'='*60}")
    print(f"  {fname}")
    print(f"{'='*60}")

    t0 = time.time()

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(path)
    )

    row_count = df.count()
    print(f"  Rows: {row_count:>10}  |  Cols: {len(df.columns)}")

    # ---- NULL CHECK ----
    null_exprs = [
        count(when(col(c).isNull(), c)).alias(c)
        for c in df.columns
    ]
    null_row = df.select(null_exprs).collect()[0]
    null_cols = []
    for c in df.columns:
        n = null_row[c]
        if n > 0:
            pct = n / row_count * 100
            null_cols.append((c, n, pct))

    if null_cols:
        print("  NULLS:")
        for col_name, n, pct in null_cols:
            print(f"    {col_name:40s} {n:>6} ({pct:.1f}%)")
    else:
        print("  NULLS: none")

    # ---- NUMERIC COLUMN CHECK ----
    for field in df.schema.fields:
        if field.dataType.typeName() in ("integer", "long", "double", "float", "decimal"):
            stats = df.select(
                min(field.name).alias("min"),
                max(field.name).alias("max"),
                count(when(col(field.name) < 0, 1)).alias("negatives"),
                count(when(col(field.name) == 0, 1)).alias("zeros"),
            ).collect()[0]
            issues = []
            if stats["negatives"] > 0:
                issues.append(f"neg={stats['negatives']}")
            if stats["zeros"] > 0:
                issues.append(f"zeros={stats['zeros']}")
            if issues:
                print(f"  {field.name + ':':38s} {', '.join(issues)}")

    # ---- CATEGORICAL (string) CHECK ----
    for field in df.schema.fields:
        if field.dataType.typeName() == "string":
            distinct_count = df.select(countDistinct(field.name)).collect()[0][0]
            if distinct_count < 20:
                vals = sorted(
                    [r[0] for r in df.select(field.name).distinct().collect()]
                )
                print(f"  {field.name:40s} {distinct_count} values: {vals}")
            elif distinct_count > row_count * 0.95:
                pass  # high cardinality string — skip printing

    # ---- DATE RANGE CHECK ----
    for field in df.schema.fields:
        if field.dataType.typeName() in ("timestamp", "date"):
            date_stats = df.select(
                min(field.name).alias("min_date"),
                max(field.name).alias("max_date"),
            ).collect()[0]
            print(f"  {field.name:40s} range: [{date_stats['min_date']}] .. [{date_stats['max_date']}]")

    print(f"  [checked in {time.time() - t0:.1f}s]")

spark.stop()
print(f"\nTotal time: {time.time() - t_start:.1f}s")
print("Done.")
