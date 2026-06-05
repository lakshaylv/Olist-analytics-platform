import duckdb

conn = duckdb.connect("olist.duckdb")

tables = {
    "fact_order_items": "data/curated/fact_order_items/*.parquet",
    "dim_customer": "data/curated/dim_customer/*.parquet",
    "dim_seller": "data/curated/dim_seller/*.parquet",
    "dim_product": "data/curated/dim_product/*.parquet",
    "seller_performance_summary": "data/processed/seller_performance_summary/*.parquet",
    "product_performance_summary": "data/processed/product_performance_summary/*.parquet",
    "category_performance_summary": "data/processed/category_performance_summary/*.parquet",
}

for table_name, parquet_path in tables.items():
    print(f"Loading {table_name}...")

    conn.execute(f"""
       CREATE OR REPLACE TABLE {table_name} AS
       SELECT *
       FROM read_parquet('{parquet_path}') 
    """)

    count = conn.execute(
        f"SELECT COUNT(*) FROM {table_name}"
    ).fetchone()[0]

    print(f" {table_name}: {count} rows")


conn.close()

print("Done.")
