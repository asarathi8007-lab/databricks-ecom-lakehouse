# E-Commerce Lakehouse Architecture

## 1. Overview

This project implements an end-to-end E-Commerce Data Engineering and Analytics Platform using Databricks, PySpark, SQL, and Delta Lake.

The architecture follows the **Medallion Architecture**, organizing data into three layers: Bronze, Silver, and Gold. Each layer progressively improves data quality and transforms raw data into business-ready analytics.

## 2. Architecture Diagram

```mermaid
flowchart TD
    A["Olist Brazilian E-Commerce Dataset"]

    A --> B["Raw CSV Files"]

    B --> C["Bronze Layer<br/>Raw Data Ingestion<br/>Delta Tables"]

    C --> D["Silver Layer<br/>Data Cleaning<br/>Type Casting<br/>Deduplication<br/>Standardization"]

    D --> E["Gold Layer<br/>Business Aggregations<br/>Analytical Data Models"]

    E --> F1["Sales Summary"]
    E --> F2["Customer Analytics"]
    E --> F3["Product Performance"]
    E --> F4["Payment Analytics"]
    E --> F5["Delivery Analytics"]
    E --> F6["Review Analytics"]

    F1 --> G["Databricks AI/BI Dashboard"]
    F2 --> G
    F3 --> G
    F4 --> G
    F5 --> G
    F6 --> G

    G --> H["Business Insights and Reporting"]
```

## 3. Data Source

The project uses the Olist Brazilian E-Commerce dataset, which contains information about customers, orders, products, payments, sellers, deliveries, and reviews.

The following nine datasets are ingested:

| Dataset | Records |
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

## 4. Medallion Architecture

### Bronze Layer – Raw Data Ingestion

The Bronze layer stores the source CSV data in Delta tables.

**Responsibilities:**
- Read raw CSV files.
- Preserve source data for downstream processing.
- Apply initial schema handling.
- Store ingested data as Delta tables.

**Output:** Nine Bronze tables under `workspace.bronze`.

### Silver Layer – Data Cleaning and Transformation

The Silver layer prepares the ingested data for reliable analysis.

**Responsibilities:**
- Handle missing and duplicate records.
- Convert columns to appropriate data types.
- Parse date and timestamp fields.
- Standardize text values.
- Clean and validate datasets.
- Prepare consistent tables for analytical processing.

**Output:** Nine cleaned Silver tables under `workspace.silver`.

### Gold Layer – Business Analytics

The Gold layer contains business-oriented analytical tables created using PySpark and SQL.

**Analytical tables:**

1. **Sales Summary:** Monthly revenue, order volume, customer counts, and average order value.
2. **Customer Analytics:** Customer spending, order frequency, and average order value.
3. **Product Performance:** Product revenue, units sold, and sales performance.
4. **Payment Analytics:** Payment methods, transaction values, and installment analysis.
5. **Delivery Analytics:** Delivery duration, delays, and delivery performance.
6. **Review Analytics:** Customer review scores and sentiment categories.

**Output:** Six analytical Gold tables under `workspace.gold`.

## 5. Dashboard and Reporting

The Gold tables are used to build a
