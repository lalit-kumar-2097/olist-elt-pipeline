# 📦 OLIST — Modern Data Pipeline with Medallion Architecture & dbt

## 🚀 Overview

This project implements an end-to-end modern data pipeline using **Medallion Architecture (Bronze → Silver → Gold)** to transform raw e-commerce data into analytics-ready datasets.

The pipeline leverages **dbt for modular data modeling**, **Snowflake as the data warehouse**, and **Airflow for orchestration**, enabling scalable, maintainable, and production-ready data workflows.

---

## 🧱 Architecture

**Pipeline Flow:**
S3 (Raw Data) → Snowflake (Staging) → dbt (Transformations) → Gold Layer (Marts) → Tableau (Dashboarding)

**Layers:**

* **Bronze:** Raw ingested data from S3
* **Silver:** Cleaned and standardized datasets
* **Gold:** Business-ready dimensional models

---

## 🛠️ Tech Stack

* **Cloud & Storage:** AWS S3
* **Data Warehouse:** Snowflake
* **Transformation:** dbt (Core)
* **Orchestration:** Apache Airflow
* **Visualization:** Tableau
* **Languages:** SQL, Python

---

## 📊 Data Modeling (dbt)

This project includes **17 dbt models** structured across:

### 🔹 Staging Layer

* Source-aligned models with minimal transformations
* Column renaming, type casting, and data cleaning

### 🔹 Intermediate Layer

* Business logic transformations
* Joins and aggregations
* Reusable transformation logic

### 🔹 Mart Layer (Gold)

Designed using **dimensional modeling (star schema)**:

* **Fact Tables:**

  * `fct_orders`
  * `fct_payments`

* **Dimension Tables:**

  * `dim_customers`
  * `dim_products`
  * `dim_sellers`
  * `dim_date`
  * `dim_location`

---

## ⚙️ Key Features

* ✅ **Modular dbt models** with clear layer separation
* ✅ **Reusable transformations** for maintainability
* ✅ **Analytics-ready star schema design**
* ✅ **End-to-end pipeline orchestration with Airflow**
* ✅ **Seamless integration between S3, Snowflake, and dbt**

---

## 📈 Use Cases

* E-commerce order and payment analysis
* Customer behavior insights
* Seller performance tracking
* Product-level analytics

---

## 📸 Dashboard

Interactive dashboards built in Tableau on top of the Gold layer provide:

* Order trends and revenue analysis
* Customer segmentation insights
* Product and seller performance metrics

---

## ▶️ How to Run

### 1. Clone the repository

```bash
git clone https://github.com/your-username/olist-elt-pipeline.git
cd olist-elt-pipeline
```

### 2. Configure environment

* Set up Snowflake credentials
* Configure dbt `profiles.yml`
* Set AWS access for S3

### 3. Run dbt models

```bash
dbt run
dbt test
```

### 4. Run Airflow

* Start Airflow scheduler and webserver
* Trigger DAG for pipeline execution

---

## 📌 Project Highlights

* Designed following **analytics engineering best practices**
* Demonstrates **scalable data modeling using dbt**
* Implements **Medallion Architecture for structured data flow**
* Built to simulate a **production-grade data pipeline**

---

## 🔗 Links

[* **GitHub Repository**](https://github.com/lalit-kumar-2097/olist-elt-pipeline)
| [* **Live Dashboard**](https://public.tableau.com/app/profile/lalit5642)

---

## 👤 Author

Lalit Kumar
Data Analyst | Analytics Engineering Enthusiast
