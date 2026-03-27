# Local Data Lakehouse Simulation (PySpark)

An end-to-end Data Engineering pipeline simulating a **Medallion Architecture** using Apache Spark. This project transforms raw operational data into business-ready analytics.

## 🏗️ Architecture: The Medallion Flow
This project follows the industry-standard Medallion layers to ensure data quality and scalability:

1. **Bronze (Raw):** Ingests raw CSV data from the landing zone and converts it to **Parquet** format for optimized storage and schema preservation.
2. **Silver (Cleaned/Joined):** Performs data cleansing (standardizing names to uppercase, fixing schema typos) and joins multiple entities into a **One Big Table (OBT)**.
3. **Gold (Analytics):** Aggregates the Silver data using **Spark SQL** to produce high-value business reports (e.g., Top 5 Customers by Order Volume).

## 🛠️ Tech Stack
* **Language:** Python 3.13
* **Engine:** Apache Spark (PySpark)
* **Storage Format:** Apache Parquet
* **Orchestration:** Modular Python Design (`main.py`)

## 🚀 Key Engineering Features
* **Idempotency:** The pipeline uses `.mode("overwrite")` logic, ensuring it can be run multiple times without data conflicts.
* **Resource Efficiency:** Orchestrated via a single Spark Session passed across modules to minimize JVM overhead.
* **Schema Enforcement:** Utilizes Parquet's columnar storage to maintain strict data types for downstream BI tools.

## 📋 How to Run
1. Ensure `HADOOP_HOME` and `winutils.exe` are configured for Windows.
2. Place raw data in `data_lake/`.
3. Run the orchestrator:
   ```bash
   python src/main.py
