# Olist Analytics Platform

End-to-end Data Engineering project built using PySpark.

## Pipeline

Raw CSVs → PySpark ETL → Parquet Warehouse → Aggregates → Snowflake (planned) → Power BI (planned)

## Warehouse

| Table | Rows | Type |
|-------|------|------|
| fact_order_items | 112k | Fact |
| dim_customer | 99k | Dimension |
| dim_product | 33k | Dimension |
| dim_seller | 3k | Dimension |
| seller_performance_summary | 3k | Aggregate |
| product_performance_summary | 33k | Aggregate |
| category_performance_summary | 72 | Aggregate |

## Tech Stack

Python · PySpark · Parquet · Snowflake (planned) · Power BI (planned)
