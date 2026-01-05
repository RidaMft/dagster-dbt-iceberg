# dagster_project/assets/infra/minio_buckets.py
from dagster import asset, AssetExecutionContext, Output, MetadataValue
from botocore.exceptions import ClientError
from dagster import get_dagster_logger

EXPECTED_BUCKETS = ["retail-raw", "retail-lakehouse"]

@asset(
    group_name="infra",
    compute_kind="minio",
    required_resource_keys={"minio"},
)
def minio_buckets(context: AssetExecutionContext) -> Output:
    logger = get_dagster_logger()  # ✅ logger officiel Dagster
    client = context.resources.minio.get_client()

    created = []
    already_exists = []
    errors = []

    for bucket in EXPECTED_BUCKETS:
        try:
            client.head_bucket(Bucket=bucket)
            already_exists.append(bucket)
            logger.debug(f"✅ Bucket '{bucket}' already exists.")
        except ClientError as e:
            error_code = e.response["Error"]["Code"]
            if error_code == "404":
                try:
                    client.create_bucket(Bucket=bucket)
                    created.append(bucket)
                    logger.info(f"✨ Created bucket: {bucket}")
                except Exception as ex:
                    errors.append(f"{bucket}: {ex}")
                    logger.error(f"❌ Failed to create bucket '{bucket}': {ex}")
            else:
                errors.append(f"{bucket}: {error_code}")
                logger.error(f"⚠️ Unexpected error for bucket '{bucket}': {error_code}")

    if errors:
        logger.warning("⚠️ Some buckets could not be created. See metadata.")
    else:
        logger.info("✅ All buckets are ready.")

    return Output(
        value=created + already_exists,
        metadata={
            "created": created,
            "already_exists": already_exists,
            "errors": errors,
        }
    )