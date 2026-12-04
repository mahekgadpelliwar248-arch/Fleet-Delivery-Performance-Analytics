# 🚚 Fleet & Delivery Performance Analytics

## 📌 Project Overview

Fleet & Delivery Performance Analytics is an end-to-end Data Engineering project developed using Databricks. The project focuses on analyzing logistics operations, delivery performance, route efficiency, driver productivity, and vehicle utilization.

It implements the Medallion Architecture (Bronze, Silver, and Gold) using Lakeflow Spark Declarative Pipelines and provides business insights through an interactive Databricks AI/BI Dashboard.

## 🎯 Project Objectives

- Build an end-to-end data engineering pipeline.
- Ingest and process logistics datasets.
- Implement Bronze, Silver, and Gold architecture.
- Perform data cleaning and quality validation.
- Analyze delivery, route, driver, and vehicle performance.
- Create an interactive business intelligence dashboard.
- Automate pipeline execution using Databricks Workflows.

## 🛠️ Tools & Technologies

- Databricks
- Python
- SQL
- Lakeflow Spark Declarative Pipelines
- Databricks AI/BI Dashboard
- GitHub
- Medallion Architecture

## 📂 Datasets

The project uses four synthetic logistics datasets covering January to June 2026:

| Dataset | Description |
|---|---|
| Drivers | Driver information and details |
| Vehicles | Vehicle and fleet information |
| Routes | Route and distance information |
| Deliveries | Delivery transactions and performance |

## 🏗️ Project Architecture
![Fleet & Delivery Architecture](documentation/Fleet%20%26%20Delivery%20Analytics%20Architecture.png)


### 1. Bronze Layer
- Ingested raw CSV datasets.
- Stored source data in Bronze tables.
- Implemented data ingestion using Auto Loader.

### 2. Silver Layer
- Cleaned and transformed raw data.
- Handled missing and invalid records.
- Applied data quality checks.
- Separated rejected records.

### 3. Gold Layer
Created analytics-ready performance tables:

- `gold_delivery_performance`
- `gold_route_performance`
- `gold_driver_performance`
- `gold_vehicle_performance`

## 📊 Data Processing Results

| Layer | Dataset | Records |
|---|---|---:|
| Bronze | Drivers | 47 |
| Bronze | Vehicles | 38 |
| Bronze | Routes | 25 |
| Bronze | Deliveries | 4,440 |
| Silver | Drivers | 37 |
| Silver | Vehicles | 29 |
| Silver | Routes | 21 |
| Silver | Deliveries | 4,291 |

## 📈 Key Business Insights

| KPI | Result |
|---|---:|
| Total Deliveries | 4,291 |
| On-Time Delivery Rate | 74.8% |
| Late Deliveries | 1,045 |
| Average Delay | 231.3 minutes |
| Total Routes | 24 |
| Total Drivers | 40 |
| Total Vehicles | 32 |
| Drivers Below 70% On-Time Rate | 9 |

## 📊 Interactive AI/BI Dashboard

The dashboard contains three main sections:

**1. Delivery Overview**
- Total Deliveries
- On-Time Delivery Rate
- Late Deliveries
- Average Delay

**2. Routes & Drivers**
- Total Routes
- Route On-Time Performance
- Total Drivers
- Drivers Below 70% On-Time Rate

**3. Vehicles & Fleet**
- Total Vehicles
- Breakdown Delays
- On-Time Delivery Rate
- Average Load Utilization

🔗 **Published Dashboard:**  
[View Fleet & Delivery Performance Dashboard](https://dbc-59bf8ec4-415c.cloud.databricks.com/dashboardsv3/01f1efe93be217cbab449000c9d3bca9/published?o=7474644655999878)

## ⚙️ Workflow Automation

Created a Databricks Job Workflow named:

`logistics_analytics_workflow`

- Configured an ETL Pipeline task.
- Connected the existing Fleet & Delivery Performance Analytics pipeline.
- Executed the workflow successfully.
- Verified successful execution.

## 📁 Repository Structure

```text
Fleet-Delivery-Performance-Analytics/
│
├── README.md
├── notebooks/
├── pipeline/
│   └── my_transformation.py
├── sql/
│   ├── README.md
│   └── data_validation.sql
├── dashboard/
├── documentation/
├── screenshots/
└── data/
```

## 📸 Project Screenshots

The `screenshots/` folder contains:
- Delivery Overview Dashboard
- Routes & Drivers Dashboard
- Vehicles & Fleet Dashboard
- Workflow Execution Success
- Bronze Layer Results
- Silver Layer Results
- Gold Layer Results

## 💡 Key Learning Outcomes

- Understanding end-to-end Data Engineering workflows.
- Working with Databricks and Lakeflow Spark Declarative Pipelines.
- Implementing Medallion Architecture.
- Performing data cleaning and validation using Python and SQL.
- Creating Gold-layer analytical datasets.
- Developing AI/BI dashboards.
- Automating workflows using Databricks Jobs.



Data Analytics & Data Engineering Project

🔗 GitHub: [Fleet-Delivery-Performance-Analytics](https://github.com/mahekgadpelliwar248-arch/Fleet-Delivery-Performance-Analytics)

---
