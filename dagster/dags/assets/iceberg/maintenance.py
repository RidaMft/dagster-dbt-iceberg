# assets/iceberg/maintenance.py
from dagster import (
    asset,
    AssetExecutionContext,
    get_dagster_logger,
    Output,
    MetadataValue,
    AssetCheckResult,
    asset_check,
    AssetCheckSeverity,
)
from utils import (
    BUCKET_RAW,
    BUCKET_LAKEHOUSE,
    ICEBERG_CATALOG as CATALOG,
    ICEBERG_NAMESPACE as NAMESPACE,
    TABLE_NAMES,
)
from pyspark.sql import SparkSession


MAINTENANCE_CONFIG = {
    "expire_snapshots": {
        "retain_last": 3,
        "older_than_hours": 24,
    },
    "rewrite_data_files": {
        "target_file_size_mb": 128,
        "strategy": "binpack",
    },
    "remove_orphan_files": {
        "older_than_hours": 24,
    }
}


def _run_iceberg_procedure(spark, procedure: str, args: dict) -> dict:
    """Exécute une procédure Iceberg system."""
    try:
        # ✅ Utilise CATALOG directement (pas ICEBERG_CONFIG)
        args_sql = ", ".join([
            f"'{k}' = '{v}'" if isinstance(v, str) else f"'{k}' = {v}"
            for k, v in args.items()
        ])
        sql = f"CALL {CATALOG}.system.{procedure}({args_sql})"  # ← CATALOG ici
        result = spark.sql(sql).collect()
        rows_affected = result[0][0] if result else 0
        return {"status": "success", "rows_affected": rows_affected}
    except Exception as e:
        return {"status": "error", "error": str(e)}


@asset(
    group_name="Iceberg_Maintenance",
    compute_kind="Spark",
    deps=["ingest_raw_to_iceberg"],
    required_resource_keys={"pyspark"},
    description="Maintenance automatisée de TOUTES les tables Iceberg",
)
def iceberg_maintenance(context: AssetExecutionContext) -> Output:
    logger = get_dagster_logger()
    spark = context.resources.pyspark
    cfg = MAINTENANCE_CONFIG

    results = {}

    # 📋 Liste dynamique des tables (de config.py → TABLE_NAMES = ["stores", "products", ...])
    table_names = TABLE_NAMES  
    logger.info(f"🔧 Maintenance de {len(table_names)} tables: {', '.join(table_names)}")

    # 🧹 1. Expire snapshots
    logger.info("⏳ Expiring old snapshots...")
    for table in table_names:
        res = _run_iceberg_procedure(
            spark,
            "expire_snapshots",
            {
                "table": f"'{CATALOG}.{NAMESPACE}.{table}'",
                "retain_last": cfg["expire_snapshots"]["retain_last"],
                "older_than": f"interval {cfg['expire_snapshots']['older_than_hours']} hours",
            }
        )
        results[f"expire_{table}"] = res
        if res["status"] == "success":
            logger.info(f"✅ Expired {res['rows_affected']} snapshots for {table}")
        else:
            logger.warning(f"⚠️ Expire failed for {table}: {res['error']}")

    # 📦 2. Rewrite files (toutes les tables)
    logger.info("📦 Rewriting data files...")
    for table in table_names:
        res = _run_iceberg_procedure(
            spark,
            "rewrite_data_files",
            {
                "table": f"'{CATALOG}.{NAMESPACE}.{table}'",
                "strategy": cfg["rewrite_data_files"]["strategy"],
                "options": f"map('target-file-size-bytes', '{cfg['rewrite_data_files']['target_file_size_mb'] * 1024 * 1024}')"
            }
        )
        results[f"rewrite_{table}"] = res
        if res["status"] == "success":
            logger.info(f"✅ Rewrote {res['rows_affected']} files for {table}")
        else:
            logger.warning(f"⚠️ Rewrite failed for {table}: {res['error']}")

    # 🗑️ 3. Remove orphan files
    logger.info("🗑️ Removing orphan files...")
    for table in table_names:
        res = _run_iceberg_procedure(
            spark,
            "remove_orphan_files",
            {
                "table": f"'{CATALOG}.{NAMESPACE}.{table}'",
                "older_than": f"interval {cfg['remove_orphan_files']['older_than_hours']} hours",
            }
        )
        results[f"orphan_{table}"] = res
        if res["status"] == "success":
            logger.info(f"✅ Removed {res['rows_affected']} orphan files for {table}")
        else:
            logger.warning(f"⚠️ Orphan removal failed for {table}: {res['error']}")

    return Output(
        value=results,
        metadata={
            "tables_maintained": len(table_names),
            "operations_run": len(results),
            "success_count": sum(1 for r in results.values() if r["status"] == "success"),
            "details": MetadataValue.json(results),
        },
    )


@asset_check(asset=iceberg_maintenance)
def check_maintenance_effective(result) -> AssetCheckResult:
    successful_ops = [
        k for k, v in result.items() 
        if v["status"] == "success" and v.get("rows_affected", 0) > 0
    ]
    return AssetCheckResult(
        passed=len(successful_ops) > 0,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "successful_operations": successful_ops,
        },
    )