# Large-Scale E-Commerce Sales Analysis with Hadoop, Hive & PySpark

An end-to-end big data analytics project processing 100K+ e-commerce orders using a Hadoop ecosystem stack. Covers HDFS ingestion, Hive SQL analysis, PySpark transformations with window functions, and business insight reporting.

---

## Problem Statement

E-commerce companies accumulate millions of transactional records that outgrow traditional tools like Excel or single-machine Pandas. This project demonstrates how to build a scalable analytics pipeline on the Hadoop ecosystem — ingesting raw CSV data into HDFS, querying it with Hive, and performing advanced analysis with PySpark — to surface actionable insights on revenue trends, product performance, delivery efficiency, and customer geography.

---

## Dataset

**Source:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle)

| File | Rows | Description |
|---|---|---|
| olist_orders_dataset.csv | ~100K | Order status, timestamps |
| olist_order_items_dataset.csv | ~110K | Product, price, freight per item |
| olist_products_dataset.csv | ~33K | Product category, dimensions |
| olist_customers_dataset.csv | ~100K | Customer city, state |
| olist_order_payments_dataset.csv | ~103K | Payment type, value, installments |
| olist_order_reviews_dataset.csv | ~100K | Review score, comments |

---

## Tech Stack

| Layer | Tool | Purpose |
|---|---|---|
| Storage | HDFS 3.x | Distributed file system |
| Query | Apache Hive 3.x | SQL-on-Hadoop analysis |
| Processing | PySpark 3.x | DataFrame transformations, window functions |
| Visualisation | Matplotlib | Charts and plots |
| Cluster | Hadoop pseudo-distributed | Single-node local setup |

---

## Project Structure

```
ecommerce-hadoop-analysis/
│
├── data/                          # Download CSVs from Kaggle here
│
├── hive/
│   └── ecommerce_hive.hql         # Table DDL + 12 HQL analysis queries
│
├── spark/
│   └── ecommerce_spark.py         # PySpark EDA + window functions
│
├── outputs/
│   ├── 01_monthly_revenue.png
│   ├── 02_top_categories.png
│   ├── 03_state_distribution.png
│   ├── 04_delivery_performance.png
│   └── 05_review_analysis.png
│
├── setup/
│   └── hdfs_setup.sh              # HDFS directory creation + upload commands
│
└── README.md
```

---

## Setup & How to Run

### Prerequisites

- Hadoop 3.x (pseudo-distributed mode configured)
- Apache Hive 3.x
- Python 3.8+, PySpark 3.x (`pip install pyspark`)
- Java 8 or 11

### 1. Start Hadoop services

```bash
start-dfs.sh
start-yarn.sh
# Verify: http://localhost:9870 (NameNode UI)
```

### 2. Create HDFS directories and upload data

```bash
hadoop fs -mkdir -p /ecommerce/orders
hadoop fs -mkdir -p /ecommerce/order_items
hadoop fs -mkdir -p /ecommerce/products
hadoop fs -mkdir -p /ecommerce/customers
hadoop fs -mkdir -p /ecommerce/payments
hadoop fs -mkdir -p /ecommerce/reviews

hadoop fs -put data/olist_orders_dataset.csv             /ecommerce/orders/
hadoop fs -put data/olist_order_items_dataset.csv        /ecommerce/order_items/
hadoop fs -put data/olist_products_dataset.csv           /ecommerce/products/
hadoop fs -put data/olist_customers_dataset.csv          /ecommerce/customers/
hadoop fs -put data/olist_order_payments_dataset.csv     /ecommerce/payments/
hadoop fs -put data/olist_order_reviews_dataset.csv      /ecommerce/reviews/
```

### 3. Run Hive queries

```bash
hive -f hive/ecommerce_hive.hql
# Or open Hive shell: hive
# Then: USE ecommerce; SELECT * FROM orders LIMIT 5;
```

### 4. Run PySpark analysis

```bash
spark-submit --master local[*] spark/ecommerce_spark.py
# Charts saved to outputs/
```

---

## Key Findings

1. **Peak revenue month was November 2017** — consistent with Black Friday, with 3× the average monthly order volume.
2. **São Paulo (SP) accounts for ~40% of all orders** but also has among the fastest delivery times (avg 8 days).
3. **Top revenue category: bed, bath & table** — consistently in the top 3 across all years.
4. **Late delivery rate is ~7.5%** — states in the North and Northeast region average 20+ days per delivery vs 8 days in the Southeast.
5. **87% of reviews are 4 or 5 stars**, but categories like "security and services" and "diapers & hygiene" score below 3.5 avg.
6. **Credit card is the dominant payment method** (74% of transactions), with avg 3.7 installments per order.

---

## Hadoop Concepts Demonstrated

- HDFS `put`, `ls`, `mkdir`, `cat` commands
- External Hive tables with `LOCATION` pointing to HDFS
- HiveQL window functions (`OVER`, `PARTITION BY`)
- PySpark `DataFrame` API and `spark.sql()` interoperability
- PySpark window functions — `rank()`, `sum().over()`, running totals
- Spark `createOrReplaceTempView` for SQL queries on DataFrames
- Writing aggregated results back to HDFS with `df.write.csv()`

---

## Resume Description

**Large-Scale E-Commerce Analysis using Hadoop, Hive & PySpark**
`Hadoop · HDFS · Apache Hive · PySpark · Matplotlib · Python`

Built an end-to-end big data pipeline ingesting 100K+ order records into HDFS, creating external Hive tables for SQL analysis, and performing advanced transformations in PySpark including window functions for running revenue totals and category rankings. Identified a 7.5% late delivery rate with regional disparities of up to 2.5× and surfaced top revenue categories driving business growth.

---

## Author

**[Your Name]**
[LinkedIn](https://linkedin.com/in/yourprofile) · [Portfolio](https://yourportfolio.com)

---

## License

MIT License. Dataset is CC0 via Kaggle.
