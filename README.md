# E-Commerce Data Engineering & Analytics Platform

An end-to-end E-Commerce Lakehouse project built using **Databricks, PySpark, SQL, and Delta Lake**. This project processes raw e-commerce data through a Medallion Architecture and transforms it into business-ready analytics.

## Project Overview

This project uses the Olist Brazilian E-Commerce dataset to build a data engineering pipeline and generate insights into sales, customers, products, payments, deliveries, and customer reviews.

## Architecture

The project follows the Medallion Architecture:

- **Bronze Layer:** Ingests raw CSV datasets into Delta tables.
- **Silver Layer:** Cleans, transforms, and prepares the data for analysis.
- **Gold Layer:** Creates analytical tables for business reporting and dashboards.

`Bronze → Silver → Gold → Databricks AI/BI Dashboard`

## Technology Stack

- Databricks
- PySpark
- SQL
- Delta Lake
- Databricks AI/BI Dashboards
- GitHub

## Dataset

The project uses the Olist Brazilian E-Commerce dataset.

| Dataset | Bronze Records |
|---|---:|
| Customers | 99,441 |
| Orders | 99,441 |
| Order Items | 112,650 |
| Payments | 103,886 |
| Products | 32,951 |
| Reviews | 98,410 |
| Sellers | 3,095 |
| Geolocation | 738,332 |
| Category Translation | 71 |

## Gold Analytics Tables

The Gold layer contains six analytical tables:

1. **Sales Summary** – Monthly revenue, orders, customers, and average order value.
2. **Customer Analytics** – Customer-level spending and order analysis.
3. **Product Performance** – Product revenue, units sold, and order performance.
4. **Payment Analytics** – Payment methods, transaction values, and installments.
5. **Delivery Analytics** – Delivery duration and delivery performance.
6. **Review Analytics** – Customer review scores and sentiment categories.

## Dashboard Contents

The Databricks dashboard provides the following insights:

- Total Revenue
- Total Orders
- Unique Customers
- Average Order Value
- Monthly Revenue Trend
- Payment Method Distribution
- Delivery Performance
- Customer Review Distribution
- Top 10 Products by Revenue
- Customer Spending Analysis
- Monthly Order Volume Trend



## Dashboard

The Databricks AI/BI dashboard provides insights into sales, customers, products, payments, deliveries, and reviews.

[View Dashboard PDF](screenshots/E-Commerce%20Sales%20%26%20Business%20Analytics%20Dashboard.pdf)

[Open Live Databricks Dashboard](https://dbc-038472a2-5bfb.cloud.databricks.com/dashboardsv3/01f1f2bc2f9c1c1eb67d586b9cf2678b/published?o=7474647819180217)


## Repository Structure

```text
databricks-ecom-lakehouse/
├── docs/
│   └── architecture.md
├── notebooks/
│   ├── bronze/
│   │   └── 01_bronze_ingestion.py
│   ├── silver/
│   │   └── 02_silver_transformation.py
│   └── gold/
│       ├── 01_gold_sales_summary.py
│       ├── 02_gold_customer_analytics.py
│       ├── 03_gold_product_performance.py
│       ├── 04_gold_payment_analytics.py
│       ├── 05_gold_delivery_analytics.py
│       ├── 06_gold_review_analytics.py
│       └── 07_gold_sql_analytics.py
├── screenshots/
├── .gitignore
├── LICENSE
└── README.md
```

## Notebooks

### Bronze Layer
- [Bronze Data Ingestion](notebooks/bronze/01_bronze_ingestion.py)

### Silver Layer
- [Silver Data Transformation](notebooks/silver/02_silver_transformation.py)

### Gold Layer
- [Sales Summary](notebooks/gold/01_gold_sales_summary.py)
- [Customer Analytics](notebooks/gold/02_gold_customer_analytics.py)
- [Product Performance](notebooks/gold/03_gold_product_performance.py)
- [Payment Analytics](notebooks/gold/04_gold_payment_analytics.py)
- [Delivery Analytics](notebooks/gold/05_gold_delivery_analytics.py)
- [Review Analytics](notebooks/gold/06_gold_review_analytics.py)
- [SQL Analytics](notebooks/gold/07_gold_sql_analytics.py)

### Architecture
- [View Project Architecture](docs/architecture.md)



## Key Learning Outcomes

- Building a data pipeline using PySpark.
- Implementing Medallion Architecture.
- Working with Delta tables in Databricks.
- Performing data cleaning and transformations.
- Writing analytical SQL queries.
- Developing business intelligence dashboards.
- Managing project code using GitHub.

## Project Status

**Completed:** Bronze ingestion, Silver transformations, Gold analytics, and Databricks dashboard.

**Future Enhancements:** Pipeline orchestration, automated data quality checks, incremental processing, and performance optimization.
