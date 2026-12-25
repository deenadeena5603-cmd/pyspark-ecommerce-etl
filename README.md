# PySpark E-Commerce Sales ETL Project

A beginner-friendly, end-to-end Apache Spark (PySpark) ETL pipeline that reads raw CSV files, cleans and transforms data using Spark DataFrames, and writes analytics summaries to Parquet and CSV.

## Project Structure

```text
├── data/
│   ├── raw/
│   │   ├── customers.csv        # Sample customer records
│   │   └── orders.csv           # Sample orders (includes duplicates, nulls, cancelled)
│   └── processed/               # Generated Parquet & CSV outputs
├── src/
│   ├── spark_session.py         # Local SparkSession builder
│   ├── extract.py               # Schema-enforced CSV readers
│   ├── transform.py             # Cleaning, joining, and aggregation logic
│   └── load.py                  # Parquet and CSV writers
├── tests/
│   └── test_transform.py        # pytest unit tests for transformations
├── main.py                      # End-to-end pipeline entry point
└── requirements.txt
```

## How to Run

Activate your virtual environment first:

```powershell
.\.venv\Scripts\Activate.ps1
```

Run the ETL pipeline:

```powershell
python main.py
```

Keep the Spark Web UI dashboard (`http://localhost:4040`) open after the pipeline finishes:

```powershell
python main.py --keep-ui
```

Run the unit tests:

```powershell
pytest -v
```

## Screenshots

### 1. Pipeline Execution (`main.py`)
![Pipeline Extract and Transform](screenshots/01_pipeline_extract_transform.jpg)
![Pipeline Summary Output](screenshots/02_pipeline_summary_output.png)

### 2. Unit Tests (`pytest -v`)
![Pytest Results](screenshots/03_pytest_results.png)

### 3. Spark Web UI Dashboard (`localhost:4040`)
#### Completed Jobs
![Spark UI Jobs](screenshots/04_spark_ui_jobs.jpg)

#### Stage DAG Visualization
![Spark UI DAG](screenshots/05_spark_ui_dag.png)

#### SQL / DataFrame Execution Plan
![Spark SQL Plan Scan](screenshots/06_spark_sql_plan.png)
![Spark SQL Plan Write](screenshots/07_spark_sql_write.png)
