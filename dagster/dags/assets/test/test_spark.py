from dagster import asset, AssetExecutionContext, Output, MetadataValue, get_dagster_logger
from pyspark.sql import SparkSession
import boto3
from botocore.exceptions import ClientError


@asset(
    group_name="test",
    compute_kind="Infra",
    required_resource_keys={"minio", "pyspark"},
)
def test_all_infra(context: AssetExecutionContext) -> Output[dict]:
    """
    Test complet de l'infrastructure :
    1. MinIO (list buckets)
    2. Spark (connexion + version)
    3. Iceberg (SHOW NAMESPACES)
    """
    results = {}
    logger = get_dagster_logger()

    # 🔹 1. Test MinIO
    try:
        client = context.resources.minio.get_client()
        buckets = client.list_buckets()["Buckets"]
        bucket_names = [b["Name"] for b in buckets]
        results["minio"] = {
            "status": "✅ ok",
            "buckets": bucket_names,
            "bucket_count": len(bucket_names),
        }
        logger.info(f"✅ MinIO: {len(bucket_names)} buckets")
    except Exception as e:
        results["minio"] = {"status": "❌ failed", "error": str(e)}
        logger.error(f"❌ MinIO test failed: {e}")

    # 🔹 2. Test Spark
    try:
        spark: SparkSession = context.resources.pyspark
        version = spark.version
        master = spark.conf.get("spark.master")
        count = spark.range(5).count()
        results["spark"] = {
            "status": "✅ ok",
            "version": version,
            "master": master,
            "simple_job": count == 5,
        }
        logger.info(f"✅ Spark {version} connected to {master}")
    except Exception as e:
        results["spark"] = {"status": "❌ failed", "error": str(e)}
        logger.error(f"❌ Spark test failed: {e}")

    # 🔹 3. Test Iceberg
    try:
        # Dépend de Spark donc dans le même try
        namespaces = spark.sql("SHOW NAMESPACES").collect()
        ns_list = [row.namespace for row in namespaces]
        results["iceberg"] = {
            "status": "✅ ok",
            "namespaces": ns_list,
            "namespace_count": len(ns_list),
        }
        logger.info(f"✅ Iceberg: {len(ns_list)} namespaces")
    except Exception as e:
        results["iceberg"] = {"status": "❌ failed", "error": str(e)}
        logger.error(f"❌ Iceberg test failed: {e}")

    # ✅ Global status
    all_ok = all(r["status"] == "✅ ok" for r in results.values())
    final_status = "✅ ALL OK" if all_ok else "⚠️ PARTIAL FAILURE"

    return Output(
        value=results,
        metadata={
            "status": final_status,
            "minio": results["minio"]["status"],
            "spark": results["spark"]["status"],
            "iceberg": results["iceberg"]["status"],
            "details": MetadataValue.json(results),
        },
    )