# Cloud Data Warehousing and PySpark Analytics

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Jupyter](https://img.shields.io/badge/Jupyter-Notebook-F37626?logo=jupyter&logoColor=white)](notebooks/pyspark-warehouse-analytics.ipynb)
[![Open in Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/DatAmin-labs/pyspark-cloud-data-warehouse-analytics/blob/main/notebooks/pyspark-warehouse-analytics.ipynb)
[![Smoke test](https://github.com/DatAmin-labs/pyspark-cloud-data-warehouse-analytics/actions/workflows/smoke-test.yml/badge.svg)](https://github.com/DatAmin-labs/pyspark-cloud-data-warehouse-analytics/actions/workflows/smoke-test.yml)
[![License: MIT](https://img.shields.io/badge/Code-MIT-yellow.svg)](LICENSE)

An end-to-end MSc Big Data coursework project that turns the AdventureWorksDW sample into an analysis-ready star schema with PySpark. It combines cloud data warehouse evaluation, dimensional modelling, data-quality remediation, exploratory analysis, regression, and customer segmentation.

> **Core engineering result:** a date-dimension coverage failure left only 14 of 60,398 internet-sales rows with a mapped year. Deriving fallback time attributes from the fact table's `OrderDateKey` restored temporal coverage for every transaction without discarding valid sales data.

![Monthly sales after restoring temporal coverage](assets/monthly-sales-trend.png)

## Why this project matters

Real analytics work is rarely just plotting a clean table. This project demonstrates how to identify a warehouse integrity problem, preserve the fact-table grain, construct an analytical model, and translate the resulting data into business recommendations.

The repository demonstrates:

- distributed data preparation and aggregation with PySpark;
- profiling of 20 dimension and fact tables;
- star-schema modelling across product, promotion, customer, geography, and time;
- referential-integrity diagnosis and resilient date handling;
- business analysis of revenue, promotion, geography, seasonality, and customer attributes;
- PySpark MLlib regression and K-means customer segmentation;
- evaluation of AWS Redshift and Azure Synapse for different workload patterns.

## Dataset and analytical scope

The repository contains 20 CSV tables derived from Microsoft's AdventureWorksDW sample:

| Component | Scale |
|---|---:|
| Internet sales fact | 60,398 transactions |
| Customers | 18,484 |
| Products | 606 |
| Geographies | 655 |
| Date dimension | 2,191 dates |
| Total internet-sales revenue | $29.36M |
| Fact-table date range | December 2010 - January 2014 |

The analysis-ready sales star retains the original 60,398-row transaction grain and enriches it with descriptive attributes from the surrounding dimensions.

## Warehouse design

```mermaid
erDiagram
    FACT_INTERNET_SALES }o--|| DIM_PRODUCT : ProductKey
    FACT_INTERNET_SALES }o--|| DIM_PROMOTION : PromotionKey
    FACT_INTERNET_SALES }o--|| DIM_CUSTOMER : CustomerKey
    DIM_CUSTOMER }o--|| DIM_GEOGRAPHY : GeographyKey
    FACT_INTERNET_SALES }o--o| DIM_DATE : OrderDateKey

    FACT_INTERNET_SALES {
        int ProductKey
        int CustomerKey
        int PromotionKey
        int OrderDateKey
        int OrderQuantity
        decimal SalesAmount
    }
    DIM_PRODUCT {
        int ProductKey
        string ProductName
        int ProductSubcategoryKey
    }
    DIM_PROMOTION {
        int PromotionKey
        string PromotionType
        decimal DiscountPct
    }
    DIM_CUSTOMER {
        int CustomerKey
        int GeographyKey
        decimal YearlyIncome
        string Occupation
    }
    DIM_GEOGRAPHY {
        int GeographyKey
        string City
        string CountryRegionCode
    }
    DIM_DATE {
        int DateKey
        int CalendarYear
        int MonthNumberOfYear
    }
```

The date relationship is shown as optional because the supplied dimension ends before most fact-table dates. The notebook preserves the dimensional join where available and derives year, quarter, and month from the integer date key as a fallback.

## Key findings

### 1. Revenue is highly concentrated

Bikes generated approximately 96.5% of internet-sales revenue, with Accessories and Clothing contributing the remainder. This creates product-concentration risk and makes inventory planning for the dominant category especially important.

![Revenue concentration by product category](assets/revenue-pareto.png)

### 2. Promotion type matters more than blanket discounting

New Product promotions produced the highest average sales value, while No Discount transactions generated most total revenue because they dominated order volume. The result supports targeted launch incentives rather than assuming deeper discounts automatically create more value.

![Average order value by promotion type](assets/promotion-effectiveness.png)

### 3. Geography reflects both volume and order value

The United States generated the most revenue by transaction volume, while Australia delivered a materially higher average order value. Regional performance therefore requires both total-sales and per-order analysis.

![Internet sales by country](assets/sales-by-country.png)

### 4. Restored dates reveal growth and seasonality

After recovering dates from `OrderDateKey`, the analysis exposed multi-year sales growth and clear seasonal movement that the original date join had hidden.

### 5. Customer segments support differentiated engagement

K-means clustering separated 18,484 customers into three behavioural groups. The highest-value cluster averaged approximately $2,195 in total sales, compared with $1,327 for the lowest-value cluster.

![Average total sales by customer cluster](assets/customer-clusters.png)

## Predictive analytics

A PySpark MLlib linear regression model was used to demonstrate that the warehouse supports downstream predictive workloads.

| Metric | Result |
|---|---:|
| Test split | 20% |
| RMSE | $415.84 |
| R-squared | 0.803 |

The model is intentionally illustrative rather than production-optimised. Its relatively strong fit is partly explained by the close mathematical relationship among sales amount, price, quantity, and discount variables; this should not be interpreted as proof of causal forecasting performance.

## Cloud platform evaluation

The accompanying report compares AWS Redshift and Azure Synapse across scalability, elasticity, ecosystem integration, operational usability, and cost patterns. Its recommendation is workload-dependent:

- **Azure Synapse:** attractive for variable workloads and organisations invested in the Microsoft analytics ecosystem.
- **AWS Redshift:** attractive for predictable, warehouse-heavy workloads in established AWS environments.

The platform comparison is a point-in-time academic assessment; cloud features and pricing change frequently and should be revalidated before procurement decisions.

## Repository structure

```text
.
|-- assets/                              # Selected result visualisations
|-- data/                                # AdventureWorksDW CSV extracts
|   `-- README.md                        # Data inventory and provenance
|-- notebooks/
|   `-- pyspark-warehouse-analytics.ipynb
|-- report/
|   `-- cloud-data-warehousing-analysis.pdf
|-- scripts/                              # Fast end-to-end Spark validation
|-- src/warehouse_analytics/              # Reusable warehouse pipeline
|-- CITATION.cff
|-- LICENSE
|-- NOTICE
`-- requirements.txt
```

## Run the project

### Local Jupyter

Java 17 and Python 3.10+ are recommended.

```bash
git clone https://github.com/DatAmin-labs/pyspark-cloud-data-warehouse-analytics.git
cd pyspark-cloud-data-warehouse-analytics
python -m venv .venv
python -m pip install -r requirements.txt
jupyter lab notebooks/pyspark-warehouse-analytics.ipynb
```

The notebook automatically searches for the repository's `data/` directory. Run Jupyter from the repository root or from `notebooks/`.

### Five-minute validation

This command runs the reusable Spark pipeline against the included data and verifies the fact-table grain, date recovery, revenue reconciliation, and product joins:

```bash
python -m pip install -r requirements-smoke.txt
python scripts/smoke_test.py
```

Expected checks include 60,398 fact rows, 14 original date-dimension matches, 60,398 recovered dates, and $29,358,677.22 reconciled revenue. GitHub Actions runs the same validation on every push and pull request.

### Runtime expectations

| Workflow | Typical requirement |
|---|---|
| Smoke test | Approximately 5-10 minutes on a first install, then under 2 minutes; 4 GB RAM |
| Full local notebook | Approximately 15-30 minutes; Java 17 and 8 GB RAM minimum |
| Google Colab | Approximately 10-25 minutes after repository clone and Spark installation |

Actual times vary by hardware and package-download speed. Saved outputs allow reviewers to inspect the analysis without rerunning the full notebook.

### Google Colab

Use the **Open in Colab** badge at the top of this README. The setup cell clones the repository automatically when needed; it also supports `/content/PBD_Datasets` and a `PBD_Datasets` folder in Google Drive.

## Limitations and next steps

- The dimension date coverage is incomplete relative to the sales fact table.
- Revenue analysis lacks margin and profitability measures.
- Customer clustering uses a predefined value of `k=3`; silhouette analysis would strengthen model selection.
- Regression should be extended with leakage review, cross-validation, residual diagnostics, and out-of-time validation.
- A production version would add automated data-quality tests, partitioned Parquet storage, orchestration, and BI dashboards.

## Author and academic context

**Amin Mohammed Adahman**<br>
MSc Big Data, University of Derby

The full coursework report is available at [report/cloud-data-warehousing-analysis.pdf](report/cloud-data-warehousing-analysis.pdf).

## Data source and licence

AdventureWorksDW is a Microsoft sample data warehouse. Microsoft distributes its SQL samples under the MIT License; see [data/README.md](data/README.md) for provenance. The repository's source code is MIT-licensed. The academic report and written narrative remain copyright of the author; see [NOTICE](NOTICE).
