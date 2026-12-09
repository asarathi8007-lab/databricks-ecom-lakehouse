# Data Quality Checks

## Overview

Data quality validation is performed across the Bronze, Silver, and Gold layers to ensure data consistency and reliability.

## Bronze Layer

| Dataset | Expected Records |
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

## Silver Layer

Validation areas:
- Null value handling
- Duplicate record handling
- Data type consistency
- Date parsing
- Text standardization

## Gold Layer

Validation areas:
- Aggregation accuracy
- Unique customer validation
- Duplicate key checks
- Revenue and order metric consistency
- Analytical table record counts

## Future Improvements

- Automated data quality checks
- Null threshold monitoring
- Referential integrity checks
- Pipeline failure alerts

## Validation Results

| Validation | Result |
|---|---|
| Bronze ingestion | Passed |
| Bronze record count verification | Passed |
| Silver transformations | Passed |
| Duplicate customer validation | Passed |
| Gold table creation | Passed |
| Gold analytics verification | Passed |
| Dashboard KPI validation | Passed |

### Orders
- Total records retained: 99,441
- Missing purchase timestamps: 0
- Missing approval timestamps: 160
- Missing carrier delivery timestamps: 1,783
- Missing customer delivery timestamps: 2,965
- Missing estimated delivery timestamps: 0
- Delivered orders with missing customer delivery timestamps: 8
- Missing timestamps were preserved as NULL rather than replaced with artificial values.
- The 8 delivered-order anomalies were identified and retained for data-quality transparency.

### Customer Analytics Validation

- Total records: 96,096
- Distinct customer IDs: 96,096
- Duplicate customer IDs: 0

### Gold Table Record Counts

| Gold Table | Records |
|---|---:|
| Sales Summary | 23 |
| Customer Analytics | 96,096 |
| Product Performance | 32,216 |
| Payment Analytics | 5 |
| Delivery Analytics | 99,441 |
| Review Analytics | 98,410 |
