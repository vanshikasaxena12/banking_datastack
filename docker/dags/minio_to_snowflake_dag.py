import os
import boto3
import snowflake.connector
from airflow import DAG # pyright: ignore[reportMissingImports]
from airflow.operators.python import PythonOperator # pyright: ignore[reportMissingImports]
from datetime import datetime, timedelta

# -----------------------------
# Read environment variables
# -----------------------------
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
BUCKET = os.getenv("MINIO_BUCKET")   # <-- Correct
LOCAL_DIR = os.getenv("MINIO_LOCAL_DIR", "/tmp/minio_downloads")

SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DB = os.getenv("SNOWFLAKE_DB")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")

TABLES = ["customers", "accounts", "transactions"]

# -----------------------------
# FIXED VALIDATION FUNCTION
# -----------------------------
def validate_env():
    required_vars = {
        "MINIO_ENDPOINT": MINIO_ENDPOINT,
        "MINIO_ACCESS_KEY": MINIO_ACCESS_KEY,
        "MINIO_SECRET_KEY": MINIO_SECRET_KEY,
        "MINIO_BUCKET": BUCKET,                # <-- FIXED HERE
        "SNOWFLAKE_USER": SNOWFLAKE_USER,
        "SNOWFLAKE_PASSWORD": SNOWFLAKE_PASSWORD,
        "SNOWFLAKE_ACCOUNT": SNOWFLAKE_ACCOUNT,
        "SNOWFLAKE_WAREHOUSE": SNOWFLAKE_WAREHOUSE,
        "SNOWFLAKE_DB": SNOWFLAKE_DB,
        "SNOWFLAKE_SCHEMA": SNOWFLAKE_SCHEMA,
    }

    missing = [k for k, v in required_vars.items() if not v]

    if missing:
        raise ValueError(f"❌ Missing environment variables: {missing}")

# ----------------------------------------------------
# 1. DOWNLOAD PARQUET FILES FROM MINIO
# ----------------------------------------------------
def download_from_minio(**kwargs):
    validate_env()
    os.makedirs(LOCAL_DIR, exist_ok=True)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    downloaded_files = {}

    for table in TABLES:
        prefix = f"{table}/"
        print(f"🔍 Searching in MinIO prefix: {prefix}")

        objects = []
        continuation_token = None

        while True:
            if continuation_token:
                resp = s3.list_objects_v2(
                    Bucket=BUCKET, Prefix=prefix, ContinuationToken=continuation_token
                )
            else:
                resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)

            objects.extend(resp.get("Contents", []))

            if not resp.get("IsTruncated"):
                break

            continuation_token = resp.get("NextContinuationToken")

        if not objects:
            print(f"⚠️ No files found for table: {table}")
            continue

        table_dir = os.path.join(LOCAL_DIR, table)
        os.makedirs(table_dir, exist_ok=True)

        downloaded_files[table] = []

        for obj in objects:
            key = obj["Key"]

            if not key.endswith(".parquet"):
                continue

            local_path = os.path.join(table_dir, os.path.basename(key))

            s3.download_file(BUCKET, key, local_path)
            downloaded_files[table].append(local_path)

            print(f"📥 Downloaded → {local_path}")

    return downloaded_files

# ----------------------------------------------------
# 2. LOAD INTO SNOWFLAKE
# ----------------------------------------------------
def load_to_snowflake(**kwargs):
    validate_env()
    file_map = kwargs["ti"].xcom_pull(task_ids="download_minio")

    if not file_map:
        print("❌ No files downloaded from MinIO")
        return

    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    cur = conn.cursor()

    for table, files in file_map.items():
        if not files:
            print(f"⚠️ No parquet files found for table {table}")
            continue

        print(f"\n📤 Uploading files for table: {table}")

        for file_path in files:
            sf_path = f"file://{file_path}"
            cur.execute(f"PUT {sf_path} @%{table} OVERWRITE=TRUE")
            print(f"➡️ Uploaded to stage: {file_path}")

        copy_sql = f"""
            COPY INTO {table}
            FROM @%{table}
            FILE_FORMAT = (TYPE = PARQUET)
            ON_ERROR = 'CONTINUE';
        """
        cur.execute(copy_sql)
        print(f"✅ Loaded into Snowflake table: {table}")

    cur.close()
    conn.close()

# -----------------------------
# DAG DEFINITION
# -----------------------------
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="minio_to_snowflake_banking",
    default_args=default_args,
    schedule_interval="@hourly",
    start_date=datetime(2024, 11, 1),
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id="download_minio",
        python_callable=download_from_minio,
    )

    t2 = PythonOperator(
        task_id="load_snowflake",
        python_callable=load_to_snowflake,
    )

    t1 >> t2
