# Olist Analytics Platform

End-to-end Data Engineering project built using PySpark.

## Architecture

Raw CSV
→ PySpark ETL
→ Parquet Warehouse
→ DuckDB Analytics Layer
→ Power BI Dashboards

## Project Structure

```
olist-analytics-platform/
├── assets/                          # Dashboard screenshots
├── data/
│   ├── curated/                     # Fact & dimension parquet
│   ├── processed/                   # Aggregate parquet
│   └── raw/                         # Source CSVs
├── src/
│   ├── build_fact_order_items.py    # Fact table builder
│   ├── build_dimensions.py          # Dimension builders
│   ├── build_aggregates.py          # Aggregate builders
│   ├── build_duckdb.py              # DuckDB loader
│   ├── explore_dataset.py           # CSV exploration utility
│   └── quality_check_all.py         # Data quality scanner
├── olist.duckdb                     # Local DuckDB warehouse
├── olist_analytics_dashboard.pbix   # Power BI dashboard
├── README.md
└── .gitignore
```

## Warehouse Tables

### Fact
- fact_order_items

### Dimensions
- dim_customer
- dim_product
- dim_seller

### Aggregates
- seller_performance_summary
- product_performance_summary
- category_performance_summary

## Dashboard Screenshots

1. Revenue Overview Dashboard

![Revenue Overview](assets/revenue_overview_dashboard.png)

2. Seller Performance Dashboard

![Seller Performance](assets/seller_performance_dashboard.png)

3. Product Performance Dashboard

![Product Performance](assets/product_performance_dashboard.png)

## Tech Stack

- Python
- PySpark
- DuckDB
- Power BI
