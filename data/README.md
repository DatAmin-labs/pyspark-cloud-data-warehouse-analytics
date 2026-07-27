# Dataset

These files are CSV extracts from Microsoft's **AdventureWorksDW** sample data warehouse. AdventureWorksDW is designed for learning and demonstrating analytical database and business-intelligence workflows.

Official sources:

- https://learn.microsoft.com/en-us/sql/samples/adventureworks-install-configure
- https://github.com/microsoft/sql-server-samples/tree/master/samples/databases/adventure-works
- https://github.com/microsoft/sql-server-samples/blob/master/license.txt

Microsoft's SQL Server samples repository distributes its samples and templates under the MIT License.

## Inventory

| Table group | Files | Purpose |
|---|---:|---|
| Dimensions | 15 | Accounts, customers, products, promotions, geography, organisation, dates, currency, scenarios, and territories |
| Facts | 5 | Internet sales, finance, currency rates, call-centre operations, and sales targets |

The principal analytical table is `FactInternetSales.csv` with 60,398 rows. The portfolio notebook joins it to product, promotion, customer, geography, and date dimensions.

## Known data-quality issue

`DimDate.csv` covers 2005-2010, while the sales fact contains order dates through January 2014. Only 14 fact rows therefore find a matching date-dimension year. The notebook retains the dimension attributes where available and derives fallback time fields from the `YYYYMMDD`-encoded `OrderDateKey`.

## Replacing the dataset

To use a different AdventureWorksDW extract, retain the table names and column names expected by the notebook, or update the `load_csv` and join sections accordingly.
