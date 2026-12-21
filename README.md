# Market Plus Retail Data Pipeline

An incremental data pipeline on **Databricks** that loads daily retail files (sales, customers, products) for a fictional supermarket chain, Market Plus, cleans them, builds a **star schema** in Delta Lake and answers business questions with optimized PySpark queries.

It is the capstone project of the Data Engineer Bootcamp at [IT Bootcamp](https://itbootcamp.rs/kursevi/data-engineer/).

## Highlights

- **Incremental loading:** each run picks up the next unprocessed daily CSV file, so the pipeline can be run again and again without reprocessing old data.
- **Medallion layers:** `raw` (exact copy of the files), `refined` (cleaned and typed), `modeled` (star schema for analytics).
- **Upserts with `MERGE INTO`:** repeated and corrected records update existing rows instead of creating duplicates.
- **Data quality:** duplicate rows removed, types cast, phone numbers validated and standardized to E.164 with a Python UDF.
- **Orchestration:** a Databricks Job with 6 dependent tasks, failure e-mail alerts, running on serverless compute.
- **Table maintenance:** `OPTIMIZE` and `VACUUM` on all 11 tables as the last task of every run.
- **Query optimization:** 5 analytical queries rewritten to cut Spark actions, for example from 13 to 1.

## Architecture

```mermaid
flowchart LR
    F[(Daily CSV files<br/>Unity Catalog volume)] --> R[01_raw]
    R --> K[02_refined_kupci]
    R --> P[02_refined_prodaja]
    R --> PR[02_refined_proizvodi]
    K --> M[03_model]
    P --> M
    PR --> M
    M --> O[04_odrzavanje<br/>OPTIMIZE + VACUUM]
    M --> A[brzi_kod<br/>business queries]
```

![Databricks Job graph](job_run2.png)

## Data

Three kinds of CSV files, one file per day, for six days of March 2024 (2024-03-01 to 2024-03-06):

| Source | Content | Key |
|---|---|---|
| `prodaja` | sales line items (receipt, time, store, product, quantity, unit price) | `racun_id` + `product_id` |
| `kupci` | customers (name, e-mail, phone, city) | `customer_id` |
| `proizvodi` | product catalog (name, category, price) | `product_id` |

Sales rows with an empty `customer_id` are purchases without a loyalty card.

## Pipeline steps

| Notebook | Layer | What it does |
|---|---|---|
| `01_raw.py` | raw | Creates the raw tables if they do not exist, loads the next unprocessed file for each source with `read_files` (all columns as strings), and stores the source file name. Prints a message when there is nothing new. |
| `02_refined_kupci.py` | refined | Validates and formats phone numbers with the `phonenumbers` library (Serbian region, E.164). `MERGE INTO` upserts customers. |
| `02_refined_prodaja.py` | refined | Removes duplicates, casts types, calculates the line amount (`kolicina * cena`), upserts with `MERGE INTO`. |
| `02_refined_proizvodi.py` | refined | Casts prices and upserts the product catalog. |
| `03_model.py` | modeled | Builds four dimensions and the fact table. `fact_prodaja` is clustered by `datum_key` and `prodavnica_id`. |
| `04_odrzavanje.py` | maintenance | Runs `OPTIMIZE` and `VACUUM` on all raw, refined and modeled tables. |
| `brzi_kod.py` | analytics | Five optimized business queries on the modeled layer. |
| `job` | orchestration | Databricks Job definition: dependencies, 2-minute trigger (paused), failure alerts. |

## Data model

A star schema in the `projekat_modeled` schema:

| Table | Rows | Description |
|---|---|---|
| `fact_prodaja` | 22,735 | one row per sold product on a receipt |
| `dim_kupac` | 5,180 | customers |
| `dim_proizvod` | 65 | products and categories |
| `dim_prodavnica` | 11 | stores, with a generated surrogate key |
| `dim_datum` | 6 | dates, with an integer key (`yyyyMMdd`) |

## Results

### Row counts after all job runs

| Table | Raw | Refined |
|---|---|---|
| sales | 22,948 | 22,735 |
| customers | 5,380 | 5,180 |
| products | 65 | 65 |

The raw layer keeps every daily file as it arrived, so it contains repeated records. The refined layer keeps one current row per key. `MERGE INTO` on day two inserted 30 new customers and updated 40 existing ones. 109 customers in the refined layer have no valid phone number.

### Business questions (all amounts in the data's currency, dinars)

| Question | Answer |
|---|---|
| Store with the highest revenue | Market Plus Online, 4,410,648.94 |
| Receipts above 10,000 | 340 |
| Category with the highest revenue | Cosmetics, 4,588,879.35 (15.53% of all revenue) |
| Average receipt, with card | 4,526.82 |
| Average receipt, without card | 4,560.30 |
| Highest average receipt | Market Plus Medijana, customers without a card, 5,413.90 |

Best-selling product per day: Maramice 100 kom (2 days, 246 and 305 pieces), Pršuta 100g (281), Paprika 1kg (208), Četkica za zube (218), Kroasan (199).

## Query optimization

The five questions above were first written in an inefficient way and then rewritten on the star schema. The main problems were repeated actions on the same data, `collect()` into a Python loop and a Python UDF.

| Query | Spark actions before | After | What changed |
|---|---|---|---|
| A. Revenue per store | 12 | 1 | Replaced a loop over 11 stores (a full table scan per store) with one `groupBy` and a join to `dim_prodavnica`. |
| B. Receipts above 10,000 | 1 | 1 | Replaced `collect()` of 22,000+ rows and a Python loop with `groupBy` and `sum`, so the work runs distributed in Spark and only one number reaches the driver. |
| C. Revenue per category and share | 3 | 1 | The same join was executed three times. Now one query with a join, `groupBy` and a subquery for the total. |
| D. Best-selling product per day | 13 | 1 | Replaced a per-day loop (two queries per day) with one query: pieces sold per day and product, the maximum per day, then a join to the date and product dimensions. |
| E. Average receipt with and without card | 6 | 2 | Replaced a Python UDF with built-in `isNull` and `isNotNull`, and one `groupBy` for both groups. |

## Tech stack

Databricks (Jobs, serverless compute, Unity Catalog volumes), Delta Lake, Apache Spark (PySpark and Spark SQL), Python, the `phonenumbers` library, Git and GitHub.

## How to run

1. Create the schemas `projekat_raw` (with a volume named `fajlovi` and the sub-folders `prodaja`, `kupci` and `proizvodi`) and `projekat_modeled` in the `workspace` catalog.
2. Upload the daily CSV files to the matching sub-folders.
3. Import the notebooks into a Databricks workspace and create a Job from the `job` file (adjust the notebook paths and the alert e-mail).
4. Run the Job once per daily file. Each run loads the next unprocessed day.
5. Run `brzi_kod.py` to see the business queries.

## Repository structure

```
01_raw.py                   load daily files into the raw layer
02_refined_kupci.py         clean and upsert customers
02_refined_prodaja.py       clean and upsert sales
02_refined_proizvodi.py     clean and upsert products
03_model.py                 star schema (dimensions and fact table)
04_odrzavanje.py            OPTIMIZE and VACUUM
brzi_kod.py                 optimized business queries
job                         Databricks Job definition
odgovori.md                 project answers (in Serbian)
job_run.png, job_run2.png   screenshots of the Job
```

## Notes

- Table and column names are in Serbian (`prodaja` = sales, `kupci` = customers, `proizvodi` = products, `prodavnica` = store, `odrzavanje` = maintenance, `racun` = receipt).
- The Job trigger is set to every 2 minutes and is currently paused. It was used to simulate daily loads.

## Author

Andreja Mihailovic, [GitHub](https://github.com/andremih94) | [LinkedIn](https://www.linkedin.com/in/andreja-mihailovic/)
