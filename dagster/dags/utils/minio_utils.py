# utils/minio_utils.py
import boto3
from io import BytesIO
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
from botocore.exceptions import ClientError
from .config import (
    MINIO_ENDPOINT,
    MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY,
    BUCKET_RAW,
)


def get_minio_client():
    """Retourne un client boto3 configuré pour MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )


def upload_df_to_minio(
    df: pd.DataFrame,
    key: str,
    bucket: str = BUCKET_RAW,
) -> None:
    """Upload un DataFrame en Parquet sur MinIO."""
    buf = BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buf)
    buf.seek(0)
    
    client = get_minio_client()
    client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def check_buckets_exist(buckets: list) -> dict:
    """Vérifie l'existence de plusieurs buckets."""
    client = get_minio_client()
    missing = []
    for bucket in buckets:
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError:
            missing.append(bucket)
    return {"missing": missing, "all_exist": len(missing) == 0}


def table_has_data(bucket: str, prefix: str) -> bool:
    """Vérifie qu'au moins 1 objet existe avec le préfixe donné."""
    client = get_minio_client()
    response = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return len(response.get("Contents", [])) > 0