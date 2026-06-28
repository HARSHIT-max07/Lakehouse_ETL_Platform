# Lakehouse ETL Platform

![Python](https://img.shields.io/badge/Python-3.11-blue)
![PySpark](https://img.shields.io/badge/PySpark-ETL-orange)
![Delta Lake](https://img.shields.io/badge/Delta-Lake-green)
![Airflow](https://img.shields.io/badge/Airflow-Orchestration-red)
![Docker](https://img.shields.io/badge/Docker-Containerized-blue)

A production-style Data Engineering project that implements a modern Lakehouse architecture using PySpark, Delta Lake, Apache Airflow, and Docker.

The platform follows Medallion Architecture (Bronze, Silver, Gold) to ingest, clean, transform, and aggregate large-scale transactional datasets into analytics-ready data products.

---

# Architecture

![Lakehouse Architecture](screenshots/lakehouse_architecture.png)

---

# Project Overview

This project demonstrates an end-to-end batch ETL pipeline commonly used in modern data platforms.

The pipeline:

* Generates synthetic business data using Python and Faker
* Stores raw data in Delta Lake Bronze Layer
* Performs data quality validation in Silver Layer
* Creates business-ready aggregations in Gold Layer
* Orchestrates workflows using Apache Airflow
* Benchmarks processing at scales up to 2M+ records

---

# Key Achievements

* Implemented Medallion Architecture (Bronze, Silver, Gold)
* Built PySpark ETL pipelines with data quality validation
* Orchestrated workflows using Apache Airflow
* Stored curated datasets in Delta Lake
* Processed and benchmarked over 2M+ records
* Generated business-ready analytical datasets

---

# Tech Stack

## Data Processing

* PySpark
* Spark SQL

## Storage

* Delta Lake

## Orchestration

* Apache Airflow

## Infrastructure

* Docker

## Programming Language

* Python

## Data Generation

* Faker

---

# Project Structure

```text
Lakehouse_ETL_Platform
│
├── config
│   └── config.py
│
├── utils
│   └── logger.py
│
├── spark
│   ├── spark_session.py
│   ├── bronze_loader.py
│   ├── silver_transform.py
│   └── gold_transform.py
│
├── scripts
│   └── generate_data.py
│
├── data
│   ├── raw
│   ├── bronze
│   ├── silver
│   └── gold
│
├── screenshots
│   ├── lakehouse_architecture.png
│   ├── airflow_dag_success.png
│   ├── data_quality_metrics.png
│   └── gold_layer_output.png
│
└── README.md
```

---

# Medallion Architecture

## Bronze Layer

Stores raw ingested data with minimal transformation.

Tables:

* Customers
* Products
* Orders

---

## Silver Layer

Applies data quality checks and business transformations.

Operations:

* Duplicate Removal
* Null Validation
* Invalid Quantity Filtering
* Customer Enrichment
* Product Enrichment
* Revenue Calculation

---

## Gold Layer

Creates business-ready analytical datasets.

Tables:

* Revenue By Product
* Revenue By Category
* Top Customers
* Top Products

---

# Airflow Workflow Orchestration

DAG Flow:

```text
bronze_loader
      │
      ▼
silver_transform
      │
      ▼
gold_transform
```

## Airflow Execution

![Airflow DAG](screenshots/airflow_dag_success.png)

---

# Data Quality Framework

The Silver Layer validates and cleans data before promotion.

Quality Checks:

* Duplicate Removal
* Null Customer Validation
* Null Product Validation
* Negative Quantity Filtering
* Revenue Calculation

## Data Quality Metrics

![Data Quality Metrics](screenshots/data_quality_metrics.png)

---

# Gold Layer Analytics

The Gold Layer generates business-ready analytical datasets.

## Analytics Generated

* Revenue By Product
* Revenue By Category
* Top Customers
* Top Products

## Sample Output

![Gold Layer Output](screenshots/gold_layer_output.png)

---

# Dataset Generation

Synthetic datasets are generated using Python and Faker.

## Customers

| Attribute | Value                                   |
| --------- | --------------------------------------- |
| Records   | 100,000                                 |
| Columns   | customer_id, customer_name, city, state |

## Products

| Attribute | Value                                     |
| --------- | ----------------------------------------- |
| Records   | 10,000                                    |
| Columns   | product_id, product_name, category, price |

## Orders

| Attribute | Value                                                   |
| --------- | ------------------------------------------------------- |
| Records   | 2,001,000                                               |
| Columns   | order_id, customer_id, product_id, quantity, order_date |

---

# Data Quality Testing

Injected bad records to validate the pipeline.

| Issue             | Count |
| ----------------- | ----- |
| Null customer_id  | 500   |
| Null product_id   | 500   |
| Negative quantity | 500   |
| Duplicate records | 1000  |

---

# Benchmark Results

## Scale Testing

| Dataset Size         | Records Processed |
| -------------------- | ----------------- |
| Small Scale          | 101,000           |
| Medium Scale         | 501,000           |
| Large Scale          | 1,001,000         |
| Production Benchmark | 2,001,000         |

## 2M Benchmark Runtime

| Layer                  | Runtime |
| ---------------------- | ------- |
| Bronze                 | 1m 14s  |
| Silver                 | 2m 22s  |
| Gold                   | 2m 04s  |
| Total Pipeline Runtime | 5m 40s  |

---

# Key Features

* Medallion Architecture Implementation
* PySpark ETL Pipeline
* Delta Lake Storage
* Apache Airflow Orchestration
* Data Quality Framework
* Revenue Analytics
* Large-Scale Data Processing
* Dockerized Environment
* Benchmark Tested up to 2M+ Records

---

# Business Outcomes

The platform transforms raw transactional data into analytics-ready datasets for:

* Business Intelligence Dashboards
* Reporting Systems
* Data Warehouses
* Machine Learning Pipelines
* Executive Analytics

---

# Future Enhancements

* AWS S3 Integration
* Databricks Integration
* Incremental ETL Processing
* Data Quality Monitoring
* Real-Time Data Ingestion
* CI/CD Automation

---

# Author

**Harshit Verma**

B.Tech – Artificial Intelligence and Data Science Engineering.

Aspiring Data Engineering .
