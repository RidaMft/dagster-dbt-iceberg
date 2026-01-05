from dagster import (
    asset,
    AssetExecutionContext,
    get_dagster_logger,
    Output,
    MetadataValue,
    AssetCheckResult,
    asset_check,
    AssetCheckSeverity,
    DailyPartitionsDefinition,
)
from utils import (
    BUCKET_RAW,
    ICEBERG_CATALOG as CATALOG,
    ICEBERG_NAMESPACE as NAMESPACE,
    TABLE_NAMES as EXPECTED_TABLES,
    check_buckets_exist,
    ensure_namespace,
    table_has_data,
    ingest_table_to_iceberg,
)

daily_partitions = DailyPartitionsDefinition(start_date="2025-11-28")

@asset(
    group_name="Iceberg",
    compute_kind="Spark",
    deps=["minio_buckets"],
    partitions_def=daily_partitions,
    required_resource_keys={"minio", "pyspark"},
    description="Ingestion des données brutes retail (MinIO) vers Iceberg",
)
def ingest_raw_to_iceberg(context: AssetExecutionContext) -> Output:
    logger = get_dagster_logger()
    client = context.resources.minio.get_client()
    spark = context.resources.pyspark
    # 🔹 Récupérer la date de partition 
    run_date = context.partition_key  # ex: "2025-12-27"
    dynamic_prefix = f"run_date={run_date}/"
    logger.info(f"📆 Ingestion pour run_date={run_date}")
    

    try:
        # ✅ 1. Vérifie buckets
        bucket_check = check_buckets_exist([BUCKET_RAW, "retail-lakehouse"])  # ✅ dynamique
        if not bucket_check["all_exist"]:
            raise ValueError(f"Buckets manquants: {bucket_check['missing']}")
        logger.info(f"✅ Buckets confirmés: {BUCKET_RAW}, retail-lakehouse")

        # ✅ 2. Crée namespace
        ensure_namespace(spark, CATALOG, NAMESPACE)
        logger.info(f"✅ Namespace {CATALOG}.{NAMESPACE} créé")

        # ✅ 3. Ingestion (mode append par défaut)
        results = {}
        for table in EXPECTED_TABLES:
            # Vérifie données avec préfixe générique
            has_data = table_has_data(BUCKET_RAW, prefix=dynamic_prefix)
            if not has_data:
                results[table] = {"status": "skipped", "reason": "no data in MinIO"}
                logger.warning(f"⚠️ Skipping {table}: no Parquet files found")
                continue

            # 🔹 Ingestion en mode APPEND (sécurisé)
            res = ingest_table_to_iceberg(
                spark,
                table_name=table,
                prefix=dynamic_prefix,  # préfixe dynamique
                bucket_raw=BUCKET_RAW,
                catalog=CATALOG,
                namespace=NAMESPACE,
                mode="append",  # 
            )
            results[table] = res

            if res["status"] == "success":
                logger.info(
                    f"✅ {table}: +{res['new_rows']} rows (total: {res['total_rows']})"
                )
            else:
                logger.error(f"❌ {table}: {res['error']}")

        return Output(
            value=results,
            metadata={
                "tables_processed": len(EXPECTED_TABLES),
                "tables_success": sum(1 for r in results.values() if r["status"] == "success"),
                "tables_skipped": sum(1 for r in results.values() if r["status"] == "skipped"),
                "ingestion_mode": "append",
                "details": MetadataValue.json(results),
            },
        )

    except Exception as e:
        logger.error(f"❌ Ingestion échouée: {e}")
        raise


# 🔍 Asset Checks (mise à jour pour utilisation cohérente)
@asset_check(asset=ingest_raw_to_iceberg)
def check_minio_buckets(context) -> AssetCheckResult:
    client = context.resources.minio.get_client()
    res = check_buckets_exist([BUCKET_RAW, "retail-lakehouse"])
    return AssetCheckResult(
        passed=res["all_exist"],
        severity=AssetCheckSeverity.ERROR,
        metadata={"missing_buckets": res["missing"]},
    )


@asset_check(asset=ingest_raw_to_iceberg)
def check_iceberg_namespace(context) -> AssetCheckResult:
    from utils import check_namespace_exists  
    spark = context.resources.pyspark
    exists = check_namespace_exists(spark, CATALOG, NAMESPACE)
    return AssetCheckResult(passed=exists)


@asset_check(asset=ingest_raw_to_iceberg)
def check_minio_has_data(context) -> AssetCheckResult:
    client = context.resources.minio.get_client()
    empty_tables = [
        table for table in EXPECTED_TABLES
        if not table_has_data(BUCKET_RAW, prefix="run_date=/")
    ]
    return AssetCheckResult(
        passed=len(empty_tables) == 0,
        severity=AssetCheckSeverity.WARN,
        metadata={"empty_tables": empty_tables},
    )