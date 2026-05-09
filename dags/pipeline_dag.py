"""
pipeline_dag.py
---------------
Airflow DAG — ينظم كل خطوات الـ Pipeline
يشتغل كل يوم الساعة 2 صباحاً تلقائياً
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
import subprocess
import sys
import os

# ─── Default Arguments ──────────────────────────
default_args = {
    "owner":             "data-team",
    "depends_on_past":   False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "email_on_failure":  False,  # غيّرها True وضيف email لو عايز
}

# ─── DAG Definition ─────────────────────────────
with DAG(
    dag_id="ecommerce_sales_pipeline",
    description="E-Commerce Sales Pipeline: Ingest → HDFS → Spark → PostgreSQL",
    default_args=default_args,
    schedule_interval="0 2 * * *",   # كل يوم الساعة 2 صباحاً
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["pipeline", "sales", "spark", "hdfs"],
) as dag:

    # ─── Task 1: Start ──────────────────────────
    start = EmptyOperator(task_id="pipeline_start")

    # ─── Task 2: Generate Sample Data ───────────
    def generate_data_task(**context):
        """يولّد بيانات المبيعات"""
        print("⚙️  Generating sales data...")
        import pandas as pd
        import numpy as np
        import random
        from datetime import datetime, timedelta

        sys.path.insert(0, "/opt/airflow/scripts")
        from generate_data import generate_sales, generate_customers

        sales_df     = generate_sales(days=30, records_per_day=200)
        customers_df = generate_customers(n=500)

        os.makedirs("/opt/airflow/data/raw", exist_ok=True)
        sales_df.to_csv("/opt/airflow/data/raw/sales_data.csv", index=False)
        customers_df.to_csv("/opt/airflow/data/raw/customers.csv", index=False)

        print(f"✅ Generated {len(sales_df):,} sales records")
        return len(sales_df)

    generate_data = PythonOperator(
        task_id="generate_sample_data",
        python_callable=generate_data_task,
    )

    # ─── Task 3: Fetch Weather API ──────────────
    def fetch_weather_task(**context):
        """يجيب بيانات الطقس من API"""
        sys.path.insert(0, "/opt/airflow/scripts")
        from fetch_weather import fetch_weather
        import os

        weather_df = fetch_weather(days_back=30)
        weather_df.to_csv("/opt/airflow/data/raw/weather.csv", index=False)
        print(f"✅ Fetched {len(weather_df)} days of weather data")
        return len(weather_df)

    fetch_weather = PythonOperator(
        task_id="fetch_weather_api",
        python_callable=fetch_weather_task,
    )

    # ─── Task 4: Upload to HDFS ─────────────────
    def upload_hdfs_task(**context):
        """يرفع البيانات لـ HDFS باستخدام WebHDFS"""
        from datetime import datetime
        import requests
        import os

        today = datetime.now().strftime("%Y/%m/%d")
        
        # 1. Create directories
        requests.put("http://namenode:9870/webhdfs/v1/pipeline/processed?op=MKDIRS")
        requests.put("http://namenode:9870/webhdfs/v1/pipeline/output?op=MKDIRS")
        
        # 2. Upload files to HDFS
        files_to_upload = {
            "/opt/airflow/data/raw/sales_data.csv": f"/pipeline/raw/{today}/sales_data.csv",
            "/opt/airflow/data/raw/weather.csv": f"/pipeline/raw/{today}/weather.csv",
        }
        
        for local, hdfs in files_to_upload.items():
            if not os.path.exists(local):
                raise Exception(f"Local file not found: {local}")
                
            # Create HDFS directories for this day
            requests.put(f"http://namenode:9870/webhdfs/v1{os.path.dirname(hdfs)}?op=MKDIRS")
            
            # Initiate upload
            url = f"http://namenode:9870/webhdfs/v1{hdfs}?op=CREATE&overwrite=true"
            r = requests.put(url, allow_redirects=False)
            if r.status_code == 307:
                redirect_url = r.headers['Location']
                # Inside Docker Compose, "datanode" is resolvable, but sometimes it redirects with container ID.
                # Python requests handles it perfectly in standard networks.
                with open(local, 'rb') as f:
                    res = requests.put(redirect_url, data=f)
                    if res.status_code != 201:
                        raise Exception(f"Failed to upload {hdfs} via WebHDFS: {res.text}")
            else:
                raise Exception(f"WebHDFS initiation failed for {hdfs}: {r.text}")
                
        print(f"✅ Data uploaded successfully to HDFS via WebHDFS!")

    upload_to_hdfs = PythonOperator(
        task_id="upload_to_hdfs",
        python_callable=upload_hdfs_task,
    )

    # ─── Task 5: Run Spark Job ──────────────────
    spark_processing = BashOperator(
        task_id="spark_processing",
        bash_command="""
            /home/airflow/.local/bin/spark-submit \
              --master spark://spark-master:7077 \
              --conf spark.sql.shuffle.partitions=4 \
              --packages org.postgresql:postgresql:42.7.1 \
              /opt/airflow/jobs/spark_transform.py
        """,
        env={
            "HDFS_NAMENODE": "namenode:9000",
            "SPARK_MASTER_URL": "spark://spark-master:7077",
        }
    )

    # ─── Task 6: Validate Results ───────────────
    def validate_results_task(**context):
        """يتحقق إن البيانات اتحفظت صح"""
        import psycopg2

        conn = psycopg2.connect(
            host="postgres", dbname="pipeline_db",
            user="pipeline", password="pipeline"
        )
        cur = conn.cursor()

        tables = ["daily_sales_summary", "top_products", "weather_sales_correlation"]
        for table in tables:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            count = cur.fetchone()[0]
            print(f"  📊 {table}: {count:,} rows")
            if count == 0:
                raise Exception(f"❌ Table {table} is empty!")

        conn.close()
        print("✅ Validation passed - all tables have data")

    validate = PythonOperator(
        task_id="validate_results",
        python_callable=validate_results_task,
    )

    # ─── Task 7: Log Run ────────────────────────
    def log_run_task(**context):
        """يسجل نتيجة الـ pipeline run"""
        import psycopg2
        from datetime import datetime

        ti = context["task_instance"]
        generate_result = ti.xcom_pull(task_ids="generate_sample_data")

        conn = psycopg2.connect(
            host="postgres", dbname="pipeline_db",
            user="pipeline", password="pipeline"
        )
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO pipeline_runs (run_date, dag_id, status, records_processed)
            VALUES (%s, %s, %s, %s)
        """, (datetime.now().date(), "ecommerce_sales_pipeline", "SUCCESS", generate_result))
        conn.commit()
        conn.close()
        print("✅ Run logged successfully")

    log_run = PythonOperator(
        task_id="log_pipeline_run",
        python_callable=log_run_task,
    )

    # ─── End ────────────────────────────────────
    end = EmptyOperator(task_id="pipeline_end")

    # ═══════════════════════════════════════════════
    #  ترتيب الخطوات (DAG Flow)
    # ═══════════════════════════════════════════════
    #
    #  start
    #    ├── generate_data ──┐
    #    └── fetch_weather ──┤
    #                        ▼
    #                   upload_to_hdfs
    #                        ▼
    #                   spark_processing
    #                        ▼
    #                      validate
    #                        ▼
    #                      log_run
    #                        ▼
    #                       end
    #

    start >> [generate_data, fetch_weather] >> upload_to_hdfs
    upload_to_hdfs >> spark_processing >> validate >> log_run >> end
