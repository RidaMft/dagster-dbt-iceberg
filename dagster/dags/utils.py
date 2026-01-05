import os
import boto3
from io import BytesIO
import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker
from faker.providers import BaseProvider
import random
import pandas as pd

# MinIO client (optionnel : à transformer en resource Dagster plus tard)
def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://minio:9000"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minio"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minio123"),
    )

BUCKET_RAW = "retail-raw"

def upload_df_to_minio(df: pd.DataFrame, key: str):
    buf = BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buf)
    buf.seek(0)
    client = get_s3_client()
    client.put_object(Bucket=BUCKET_RAW, Key=key, Body=buf.getvalue())

# Faker setup (stateless, réinitialisé par asset)
def get_faker(seed: int = None):
    fake = Faker("fr_FR")
    if seed is not None:
        Faker.seed(seed)
        random.seed(seed)
    return fake

class RetailProvider(BaseProvider):
    def product_category(self):
        return random.choices(
            ["Épicerie", "Électronique", "Textile", "Maison", "Beauté"],
            weights=[30, 20, 20, 15, 15]
        )[0]

    def brand(self, category):
        brands = {
            "Épicerie": ["Carrefour", "Monoprix", "BioCoop", "Lidl"],
            "Électronique": ["Apple", "Samsung", "Sony", "Logitech"],
            "Textile": ["Zara", "H&M", "Nike", "Adidas"],
        }
        return random.choice(brands.get(category, ["Generic"]))


# assets/iceberg/utils.py
from typing import List, Dict, Any
from pyspark.sql import SparkSession
import boto3
from botocore.exceptions import ClientError


# 🔑 Config partagée (ou importée de config.py)
EXPECTED_BUCKETS = ["retail-raw", "retail-lakehouse"]
EXPECTED_TABLES = ["stores", "products", "employees", "sales", "inventory"]
CATALOG = "retail"
NAMESPACE = "raw"


def check_buckets_exist(client: boto3.client, buckets: List[str]) -> Dict[str, Any]:
    """Vérifie l'existence des buckets MinIO."""
    missing = []
    for bucket in buckets:
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError:
            missing.append(bucket)
    return {"missing": missing, "all_exist": len(missing) == 0}


def check_namespace_exists(spark: SparkSession, catalog: str, namespace: str) -> bool:
    """Vérifie qu'un namespace Iceberg existe."""
    try:
        spark.sql(f"USE {catalog}")
        spark.sql(f"SHOW TABLES IN {namespace}").collect()
        return True
    except Exception:
        return False


def ensure_namespace(spark: SparkSession, catalog: str, namespace: str) -> None:
    """Crée le namespace Iceberg si absent (idempotent)."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")


def check_table_has_data(client: boto3.client, bucket: str, table: str) -> bool:
    """Vérifie qu'au moins 1 fichier Parquet existe pour une table."""
    response = client.list_objects_v2(
        Bucket=bucket,
        Prefix=f"run_date=",
        MaxKeys=1,
    )
    return len(response.get("Contents", [])) > 0


def ingest_table_to_iceberg(
    spark: SparkSession,
    bucket_raw: str,
    catalog: str,
    namespace: str,
    table_name: str,
) -> Dict[str, Any]:
    """Ingeste une table de MinIO vers Iceberg."""
    try:
        # Lecture
        df = spark.read.parquet(f"s3a://{bucket_raw}/run_date=*/{table_name}.parquet")
        read_count = df.count()

        # Écriture
        (
            df.writeTo(f"{catalog}.{namespace}.{table_name}")
            .using("iceberg")
            .option("format-version", "2")
            .createOrReplace()
        )

        # Validation
        written_count = spark.table(f"{catalog}.{namespace}.{table_name}").count()

        return {
            "status": "success",
            "read_count": read_count,
            "written_count": written_count,
        }

    except Exception as e:
        return {"status": "error", "error": str(e)}