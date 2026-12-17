**# Marketplace Pulse – End-to-End E-Commerce Data Engineering Platform**



**## Project Overview**



**Marketplace Pulse is an end-to-end data engineering project built using Brazilian e-commerce marketplace data (Olist dataset). It processes approximately 99,000 orders and transforms raw data into analytical datasets for business insights.**



**The project demonstrates data cleaning, data quality validation, distributed data processing, workflow orchestration, cloud data warehousing, and dashboard development.**



**## Technology Stack**



**- \*\*Programming:\*\* Python, SQL**

**- \*\*Big Data Processing:\*\* Apache PySpark**

**- \*\*Workflow Orchestration:\*\* Apache Airflow**

**- \*\*Containerization:\*\* Docker, Docker Compose**

**- \*\*Cloud Data Warehouse:\*\* Google BigQuery**

**- \*\*Visualization:\*\* Looker Studio**



**## Architecture**



**```text**

**Raw CSV Dataset**

&#x20;     **|**

&#x20;     **v**

**PySpark Data Cleaning**

&#x20;     **|**

&#x20;     **v**

**Silver Layer**

&#x20;     **|**

&#x20;     **v**

**Data Quality Validation**

&#x20;     **|**

&#x20;     **v**

**Gold Analytical Datasets**

&#x20;     **|**

&#x20;     **v**

**Google BigQuery**

&#x20;     **|**

&#x20;     **v**

**Looker Studio Dashboard**

**```**



**Apache Airflow orchestrates the PySpark processing tasks inside Docker containers.**



**## Pipeline Workflow**



**The Airflow DAG executes these tasks in sequence:**



**1. Clean and transform raw order data.**

**2. Validate the Silver dataset.**

**3. Build seller performance analytics.**

**4. Build regional performance analytics.**

**5. Build customer segmentation analytics.**

**6. Build the order fact dataset.**

**7. Build order payment analytics.**



**## Analytical Datasets**



**The project produces the following datasets:**



**| Dataset | Purpose |**

**|---|---|**

**| silver\_orders | Cleaned order data |**

**| gold\_seller\_performance | Seller performance analysis |**

**| gold\_regional\_performance | Regional delivery analysis |**

**| gold\_customer\_analytics | Customer segmentation |**

**| gold\_order\_fact | Order-item level analytics |**

**| gold\_order\_payments | Payment analytics |**



**## Key Data Insights**



**- Processed approximately 99,441 orders.**

**- Built an order-item fact dataset containing 112,650 records.**

**- Analyzed delivery performance, seller performance, and regional trends.**

**- Identified customer purchasing segments.**

**- Created analytical datasets for business reporting.**



**## Dashboard**



**The Looker Studio dashboard provides:**



**- Total orders and key performance indicators.**

**- Monthly order trends.**

**- Delivery performance distribution.**

**- Regional performance comparison.**

**- Top seller performance.**

**- Customer segmentation.**



**## Repository Structure**



**```text**

**marketplace-pulse/**

**|**

**|-- airflow/**

**|   |-- docker/**

**|       |-- dags/**

**|       |-- Dockerfile**

**|       |-- docker-compose.yaml**

**|**

**|-- profiling/**

**|   |-- Data profiling and validation scripts**

**|**

**|-- pyspark/**

**|   |-- clean\_orders.py**

**|   |-- validate\_silver.py**

**|   |-- build\_seller\_performance.py**

**|   |-- build\_regional\_performance.py**

**|   |-- build\_customer\_analytics.py**

**|   |-- build\_order\_fact.py**

**|   |-- build\_order\_payments.py**

**|   |-- spark\_session.py**

**|**

**|-- .gitignore**

**|-- README.md**

**```**



**## Running the Project**



**### Prerequisites**



**- Python**

**- Docker Desktop**

**- Docker Compose**



**### Start Airflow**



**Navigate to the Airflow Docker directory:**



**```powershell**

**cd airflow/docker**

**```**



**Build the custom image and start the services:**



**```powershell**

**docker compose up -d --build**

**```**



**Access the Airflow web interface at:**



**```text**

**http://localhost:8080**

**```**



**Trigger the `marketplace\_pulse\_pipeline` DAG to execute the data processing workflow.**



**### Dataset**



**The raw Olist CSV dataset is not included in this repository. Place the required CSV files in the appropriate `data/raw/` directory before running the pipeline.**



**## Cloud Integration**



**The analytical datasets were loaded separately into Google BigQuery. Looker Studio connects to BigQuery to visualize the processed data.**



**\*\*Note:\*\* BigQuery loading is a separate step; the current Airflow DAG handles local PySpark data processing and orchestration.**



**## Project Objective**



**To demonstrate practical data engineering skills by building a complete data processing workflow involving distributed processing, data quality checks, orchestration, cloud warehousing, and business intelligence.**





**## Project Screenshots**



**### Airflow Pipeline Orchestration**



**The following screenshot shows the Marketplace Pulse Airflow DAG and its task execution.**



**!\[Airflow Pipeline](screenshots/airflow\_pipeline.png)**



**### Looker Studio Analytics Dashboard**



**The dashboard visualizes order trends, delivery performance, regional analysis, seller performance, and customer segmentation.**



**!\[Looker Studio Dashboard](screenshots/looker-dashboard.png)**

