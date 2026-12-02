# 🚕 Uber Trip Data Engineering Pipeline

![Azure](https://img.shields.io/badge/Microsoft%20Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Azure%20Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

An end-to-end cloud **Data Engineering and Analytics Pipeline** built on **Microsoft Azure** to ingest, cleanse, transform, model, and analyze millions of ride-hailing and taxi trip records using the **NYC Taxi & Limousine Commission (TLC) Trip Record Dataset**.

---

## 📑 Table of Contents

- [Project Overview](#-project-overview)
- [Problem Statement](#-problem-statement)
- [Data Engineering Architecture](#-data-engineering-architecture)
- [Tech Stack](#-tech-stack)
- [Dataset & Data Dictionary](#-dataset--data-dictionary)
- [Data Warehouse & Star Schema](#-data-warehouse--star-schema)
- [ETL & Data Quality Pipeline](#-etl--data-quality-pipeline)
- [Business Questions & KPIs](#-business-questions--kpis)
- [Repository Structure](#-repository-structure)
- [Setup & Execution Guide](#-setup--execution-guide)
- [Security & Data Governance](#-security--data-governance)
- [Future Enhancements](#-future-enhancements)
- [Contributors](#-contributors)

---

## 📌 Project Overview

Urban mobility platforms generate millions of trip logs every day. Analyzing these records at scale uncovers critical spatial, temporal, and financial patterns that drive fleet allocation, surge pricing, and operational strategy.

This project implements a scalable, production-style **Medallion Architecture (Bronze, Silver, Gold)** on Microsoft Azure:
1. **Automated Ingestion:** Extracts multi-million-row trip files from the NYC Taxi Dataset into cloud storage via **Azure Data Factory**.
2. **Distributed Processing:** Cleans, validates, deduplicates, and enriches raw trip records using **PySpark** on **Azure Databricks**.
3. **Dimensional Modeling:** Curates business-ready **Star Schema** tables in the Gold layer and serves them through **Azure Synapse Analytics**.
4. **Business Intelligence:** Connects **Power BI** directly to Azure Synapse to deliver interactive visual answers to six core business questions.

---

## 🎯 Problem Statement

Processing multi-million-row mobility datasets presents three major engineering challenges:
* **Scale & Performance Bottlenecks:** Single-node scripts and unoptimized databases struggle to process and aggregate millions of trip records efficiently.
* **Data Quality Anomalies:** Raw trip logs frequently contain null values, zero or negative distances, negative fares, inverted timestamps (`Dropoff Date < Pickup Date`), and duplicate rows.
* **Lack of Analytical Structure:** Without a dimensional data warehouse, querying trends across time, geography, and payment methods is slow and inconsistent.

---

## 🏗️ Data Engineering Architecture

```text
NYC Taxi Dataset
       │
       ▼
Azure Data Factory          ──► Automated batch ingestion & pipeline orchestration
       │
       ▼
Azure Data Lake Gen2        ──► Scalable hierarchical cloud storage
       │
       ▼
Bronze Layer                ──► Immutable raw trip records (Parquet/CSV)
       │
       ▼
Databricks + PySpark        ──► Distributed cleaning, validation & feature engineering
       │
       ▼
Silver Layer                ──► Cleansed, standardized & enriched Delta tables
       │
       ▼
Gold Layer                  ──► Business-level Star Schema (Facts & Dimensions)
       │
       ▼
Azure Synapse               ──► High-performance cloud data warehouse & SQL serving
       │
       ▼
Power BI                    ──► Interactive dashboards & executive KPI reporting
```

### Layer Breakdown

| Layer / Service | Responsibility |
| :--- | :--- |
| **NYC Taxi Dataset** | Public multi-million-row mobility dataset + Taxi Zone geographic lookup table. |
| **Azure Data Factory (ADF)** | Orchestrates scheduled/triggered copy pipelines from the data source into ADLS Gen2. |
| **Azure Data Lake Gen2** | Central cloud storage repository organized into `bronze`, `silver`, and `gold` containers. |
| **Bronze Layer** | Landing zone preserving raw, unmodified source data for lineage and replayability. |
| **Databricks + PySpark** | Distributed Spark compute engine executing data quality checks, transformations, and aggregations. |
| **Silver Layer** | Validated, deduplicated, and schema-enforced Delta tables enriched with derived time/location attributes. |
| **Gold Layer** | Curated dimensional tables (`Fact_Trips` and Dimensions) optimized for analytical workloads. |
| **Azure Synapse Analytics** | Enterprise SQL warehousing layer exposing Gold tables for low-latency BI queries. |
| **Power BI** | Visualization layer displaying KPI cards, geographic maps, and trend charts. |

---

## 🛠️ Tech Stack

* **Data Source:** NYC Taxi & Limousine Commission (TLC) Trip Record Dataset
* **Orchestration & Ingestion:** Azure Data Factory (ADF)
* **Cloud Storage:** Azure Data Lake Storage Gen2 (ADLS Gen2)
* **Big Data Processing:** Azure Databricks & Apache Spark (PySpark)
* **Storage Format:** Delta Lake / Apache Parquet
* **Data Warehousing:** Azure Synapse Analytics (SQL Pools)
* **Business Intelligence:** Microsoft Power BI
* **Version Control:** Git & GitHub

---

## 📊 Dataset & Data Dictionary

The pipeline ingests historical trip logs from the **NYC Taxi Dataset** along with the **NYC Taxi Zone Lookup Table** (`LocationID`, `Borough`, `Zone`, `service_zone`).

### Core Dataset Fields

| Field Name | Source Column | Data Type | Description |
| :--- | :--- | :--- | :--- |
| **Pickup Date** | `tpep_pickup_datetime` | `Timestamp` | Date and time when the passenger was picked up. |
| **Dropoff Date** | `tpep_dropoff_datetime` | `Timestamp` | Date and time when the passenger was dropped off. |
| **Pickup Location** | `PULocationID` | `Integer / String` | Geographic zone ID and neighborhood name where the trip started. |
| **Dropoff Location** | `DOLocationID` | `Integer / String` | Geographic zone ID and neighborhood name where the trip ended. |
| **Trip Distance** | `trip_distance` | `Double` | Total distance traveled during the trip (in miles). |
| **Fare Amount** | `fare_amount` | `Double` | Calculated time-and-distance trip fare (in USD). |
| **Payment Type** | `payment_type` | `Integer / String` | Payment method code and label (e.g., Credit Card, Cash, Dispute). |
| **Passenger Count** | `passenger_count` | `Integer` | Number of passengers recorded in the vehicle. |

---

## ⭐ Data Warehouse & Star Schema

In the **Gold Layer** and **Azure Synapse Analytics**, processed records are modeled into a **Star Schema** to enable fast multi-dimensional slicing and aggregation:

```text
                  ┌──────────────────────┐
                  │     Dim_DateTime     │
                  ├──────────────────────┤
                  │ DateTime_Key (PK)    │
                  │ Full_Date            │
                  │ Year / Month / Day   │
                  │ Day_of_Week          │
                  │ Hour_of_Day          │
                  │ Is_Weekend           │
                  └──────────┬───────────┘
                             │
┌────────────────────┐       │       ┌──────────────────────┐
│    Dim_Location    │       │       │   Dim_Payment_Type   │
├────────────────────┤       │       ├──────────────────────┤
│ Location_ID (PK)   │───────┼───────│ Payment_Type_ID (PK) │
│ Borough            │       │       │ Payment_Method_Name  │
│ Zone_Name          │       │       └──────────────────────┘
│ Service_Zone       │       │
└────────────────────┘       ▼
                  ┌──────────────────────┐
                  │      Fact_Trips      │
                  ├──────────────────────┤
                  │ Trip_Key (PK)        │
                  │ Pickup_DateTime_Key  │
                  │ Dropoff_DateTime_Key │
                  │ Pickup_Location_ID   │
                  │ Dropoff_Location_ID  │
                  │ Payment_Type_ID      │
                  │ Passenger_Count      │
                  │ Trip_Distance        │
                  │ Fare_Amount          │
                  │ Trip_Duration_Mins   │
                  └──────────────────────┘
```

---

## ⚙️ ETL & Data Quality Pipeline

Before data advances from **Bronze** to **Silver** and **Gold** in Azure Databricks, PySpark enforces strict validation and transformation rules:

1. **Schema Enforcement:** Casts columns to explicit Spark types (`TimestampType`, `IntegerType`, `DoubleType`).
2. **Range Validation:** Filters out invalid trips with `Trip Distance <= 0` or `Fare Amount <= 0`.
3. **Chronological Consistency:** Ensures `Dropoff Date > Pickup Date` and excludes unrealistic trip durations.
4. **Null & Default Handling:** Imputes or categorizes missing values in `Passenger Count` and `Payment Type`.
5. **Deduplication:** Removes exact duplicate trip records across composite keys (`Pickup Date`, `Dropoff Date`, `Pickup Location`, `Dropoff Location`, `Fare Amount`).
6. **Feature Engineering:** Derives `Trip_Duration_Minutes`, `Pickup_Hour`, `Day_of_Week`, and `Is_Weekend`, and joins geographic lookup names.

---

## ❓ Business Questions & KPIs

The **Azure Synapse** views and **Power BI** dashboard directly answer six core analytical business questions:

| # | Business Question | Analytical Metric / Logic | Visualization |
| :- | :--- | :--- | :--- |
| **1** | **What are the top pickup areas?** | `COUNT(Trip_Key)` grouped by `Pickup_Location` (Top 10 Zones & Boroughs) | Horizontal Bar Chart & Filled Map |
| **2** | **What are the peak hours?** | `COUNT(Trip_Key)` grouped by `Hour_of_Day` (`00:00` – `23:00`) | Area / Line Trend Chart |
| **3** | **What is the average trip cost?** | `AVG(Fare_Amount)` overall and segmented by zone & payment type | KPI Card & Breakdown Bar Chart |
| **4** | **What is the average trip distance?** | `AVG(Trip_Distance)` in miles & distance-bucket distribution | KPI Card & Histogram |
| **5** | **Which areas generate the highest revenue?** | `SUM(Fare_Amount)` grouped by `Pickup_Location` & `Dropoff_Location` | Treemap & Top Revenue Table |
| **6** | **How does demand change across days of the week?** | `COUNT(Trip_Key)` & daily average grouped by `Day_of_Week` (`Mon`–`Sun`) | Clustered Column Chart |

---

## 📁 Repository Structure

```text
Uber-Trip-Data-Engineering-Pipeline/
│
├── adf/
│   ├── linked_services/          # ADLS Gen2 & HTTP source connections
│   └── pipelines/                # Ingestion pipeline JSON definitions
│
├── databricks/
│   ├── 01_bronze_to_silver.py    # Data cleansing, validation & enrichment (PySpark)
│   ├── 02_silver_to_gold.py      # Star Schema dimensional modeling (PySpark)
│   └── utils/                    # Reusable schema & data quality helper functions
│
├── synapse/
│   ├── ddl/                      # External tables & Star Schema DDL scripts
│   └── analytical_queries/       # SQL queries answering the 6 business questions
│
├── powerbi/
│   └── Uber_Trip_Analytics.pbix  # Interactive Power BI dashboard file
│
├── docs/
│   └── Project_Proposal.pdf      # Full technical architecture & project proposal
│
└── README.md
```

---

## 🚀 Setup & Execution Guide

### Prerequisites
* An active **Microsoft Azure Subscription**
* Provisioned Azure Resources:
  * **Azure Data Lake Storage Gen2** (with `bronze`, `silver`, and `gold` containers)
  * **Azure Data Factory**
  * **Azure Databricks Workspace** (Runtime 13.3 LTS or higher)
  * **Azure Synapse Analytics Workspace**
* **Power BI Desktop**

### Step-by-Step Deployment
1. **Storage Setup:** Create the storage account with Hierarchical Namespace enabled (`ADLS Gen2`) and initialize the `bronze`, `silver`, and `gold` containers.
2. **Data Ingestion (ADF):** Import the pipeline definitions from `/adf/pipelines/`, configure Linked Services using Managed Identity or Key Vault, and run the ingestion pipeline to load raw NYC Taxi files into `bronze/`.
3. **Data Processing (Databricks):**
   * Mount or configure OAuth access to ADLS Gen2.
   * Run `01_bronze_to_silver.py` to cleanse and write Delta tables to `silver/`.
   * Run `02_silver_to_gold.py` to build `Fact_Trips` and dimension tables in `gold/`.
4. **Data Warehousing (Synapse):** Execute the SQL scripts in `/synapse/ddl/` to expose the Gold layer tables inside Azure Synapse Analytics.
5. **Visualization (Power BI):** Open `powerbi/Uber_Trip_Analytics.pbix`, update the Azure Synapse SQL endpoint connection string, and refresh the dataset.

---

## 🔒 Security & Data Governance

* **Privacy Compliance:** Uses anonymized public trip records containing zero Personally Identifiable Information (PII).
* **Identity & Access Management:** Enforces least-privilege **Role-Based Access Control (RBAC)** across ADLS Gen2 containers and Synapse workspaces.
* **Secret Management:** Uses **Azure Managed Identities** and **Azure Key Vault** to eliminate hardcoded credentials in notebooks and repositories.
* **Auditability:** Retains immutable raw data in the Bronze layer alongside row-count reconciliation logs across pipeline stages.

---

## 🔮 Future Enhancements

* **Real-Time Streaming:** Integrate **Azure Event Hubs** and **Spark Structured Streaming** to ingest and analyze live simulated trip events.
* **Weather & Event Enrichment:** Join historical NYC weather and holiday datasets to quantify weather impact on trip demand and fares.
* **Predictive Demand Forecasting:** Train ML models using **MLflow** on Azure Databricks to forecast hourly zone-level ride demand.
* **Automated Alerting:** Configure **Azure Monitor** alerts for pipeline failures and data quality threshold anomalies.

---

## 👥 Contributors

* **John Samy Hanna **
* **Ahmed Mohamed Khalaf**
* **Ahmed Mohamed Shehata**
* **Badr Mostafa**
* **Mariam Essam**
* **Ayat Khalaf**
