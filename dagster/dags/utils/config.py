import os
from typing import List

# 🔑 MinIO / S3
MINIO_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minio")
MINIO_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")
BUCKET_RAW = os.getenv("BUCKET_RAW", "retail-raw")
BUCKET_LAKEHOUSE = os.getenv("BUCKET_LAKEHOUSE", "retail-lakehouse")

# 🗃️ Iceberg
ICEBERG_CATALOG = os.getenv("ICEBERG_CATALOG", "retail")
ICEBERG_NAMESPACE = os.getenv("ICEBERG_NAMESPACE", "raw")
ICEBERG_WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", f"s3a://{BUCKET_LAKEHOUSE}/")

# 📋 Tables (modifiable ici ou via env)
TABLE_NAMES: List[str] = [
    t.strip() for t in 
    os.getenv("ICEBERG_TABLES", "stores,products,employees,sales,inventory").split(",")
]

# 🎲 Faker
FAKER_LOCALE = os.getenv("FAKER_LOCALE", "fr_FR")