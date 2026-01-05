import boto3
from io import BytesIO
import pyarrow as pa
import pyarrow.parquet as pq
from dagster import resource, InitResourceContext

class MinIOResource:
    def __init__(self, endpoint_url: str, access_key: str, secret_key: str, bucket: str):
        self.bucket = bucket
        # ✅ Timeout + retry (important pour EC2 → MinIO)
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=boto3.session.Config(
                connect_timeout=5,
                read_timeout=10,
                retries={"max_attempts": 3, "mode": "standard"},
            ),
        )

    def upload_dataframe(self, df, key: str):
        """Upload a pandas DataFrame as Parquet to MinIO/S3."""
        if df.empty:
            raise ValueError(f"Cannot upload empty DataFrame to '{key}'")

        # ✅ Écriture avec compression (économie d’espace + perf)
        buf = BytesIO()
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)

        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf.getvalue(),
            ContentType="application/octet-stream",
        )

    def get_client(self):
        return self.client


@resource(
    config_schema={
        "endpoint_url": str,
        "access_key": str,
        "secret_key": str,
        "bucket": str,
    }, 
    description="Minio resource to access to shared Minio configuration"
)
def minio_resource(init_context: InitResourceContext):
    cfg = init_context.resource_config
    return MinIOResource(
        endpoint_url=cfg["endpoint_url"],
        access_key=cfg["access_key"],
        secret_key=cfg["secret_key"],
        bucket=cfg["bucket"],
    )