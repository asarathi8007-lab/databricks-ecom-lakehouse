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
