# 🚕 Uber Trip Data Engineering Pipeline

![Azure](https://img.shields.io/badge/Microsoft%20Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Azure Synapse](https://img.shields.io/badge/Azure%20Synapse-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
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
1. **Automated Ingestion:** Extracts multi-million-row trip files from the NYC Taxi Dataset into cloud storage via **Azure Data Factory (ADF) Copy Pipelines**.
2. **Distributed Transformation:** Cleans, validates, deduplicates, and enriches raw trip records using **Azure Data Factory Mapping Data Flows**.
3. **Dimensional Modeling:** Curates business-ready **Star Schema** tables in the Gold layer and serves them through **Azure Synapse Analytics**.
4. **Business Intelligence:** Connects **Power BI** directly to Azure Synapse to deliver interactive visual answers to six core business questions.

---

## 🎯 Problem Statement

Processing multi-million-row mobility datasets presents three major engineering challenges:
- **Scale & Performance Bottlenecks:** Single-node scripts and unoptimized databases struggle to process and aggregate millions of trip records efficiently.
- **Data Quality Anomalies:** Raw trip logs frequently contain null values, zero or negative distances, negative fares, inverted timestamps (`Dropoff Date < Pickup Date`), and duplicate rows.
- **Lack of Analytical Structure:** Without a dimensional data warehouse, querying trends across time, geography, and payment methods is slow and inconsistent.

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
ADF Mapping Data Flows      ──► Distributed cleaning, validation & feature engineering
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
