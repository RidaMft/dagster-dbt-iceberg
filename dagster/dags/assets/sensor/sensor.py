from dagster import sensor, RunRequest
import boto3
import os

MINIO_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minio")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")
BUCKET_RAW = "retail-raw"

@sensor(job_name="raw_iceberg_job")
def minio_raw_sensor(context):
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
    )

    resp = s3.list_objects_v2(Bucket=BUCKET_RAW)
    if "Contents" not in resp:
        return

    # déclenchement unique par run_date
    seen_dates = set()
    for obj in resp["Contents"]:
        key = obj["Key"]
        if "run_date=" in key:
            run_date = key.split("run_date=")[1].split("/")[0]
            if run_date not in seen_dates:
                seen_dates.add(run_date)
                context.log.info(f"📥 Nouveau fichier détecté pour run_date={run_date}")
                yield RunRequest(partition_key=run_date)
