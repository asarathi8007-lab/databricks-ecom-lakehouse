# Project Setup and Execution Guide

## 1. Prerequisites

- Databricks workspace
- Databricks Free Edition or a compatible Databricks environment
- GitHub account
- Olist Brazilian E-Commerce dataset
- Basic knowledge of PySpark and SQL

## 2. Dataset Setup

Download the Olist Brazilian E-Commerce dataset and upload the CSV files to your Databricks environment.

The project uses these datasets:

- customers
- orders
- order_items
- payments
- products
- reviews
- sellers
- geolocation
- category_translation

## 3. Databricks Setup

1. Open your Databricks workspace.
2. Import or connect the project notebooks from GitHub.
3. Ensure the required catalog and schemas are available.
4. Configure the dataset file paths used by the Bronze ingestion notebook.

The project uses the following table structure:

- `workspace.bronze`
- `workspace.silver`
- `workspace.gold`

## 4. Execution Order

Run the notebooks in the following order.

### Bronze Layer
1. `01_bronze_ingestion.py`

### Silver Layer
1. `02_silver_transformation.py`

### Gold Layer
1. `01_gold_sales_summary.py`
2. `02_gold_customer_analytics.py`
3. `03_gold_product_performance.py`
4. `04_gold_payment_analytics.py`
5. `05_gold_delivery_analytics.py`
6. `06_gold_review_analytics.py`
7. `07_gold_sql_analytics.py`

## 5. Dashboard

After creating the Gold tables, open the Databricks AI/BI dashboard to explore:

- Sales performance
- Customer analytics
- Product performance
- Payment distribution
- Delivery performance
- Customer reviews

## 6. Validation

Refer to [Data Quality Checks](data_quality.md) for record counts, validation results, and Gold table checks.

## 7. Architecture

Refer to [Project Architecture](architecture.md) for the Medallion Architecture and data flow.
