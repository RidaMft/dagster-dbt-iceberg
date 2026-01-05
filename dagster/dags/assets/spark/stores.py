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
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import functions as F


@asset(
    group_name="Iceberg",
    compute_kind="Spark",
    tags={"action": "data_extraction"},
    required_resource_keys={"pyspark"},
)
def stores_icetable(context: AssetExecutionContext) -> Output[None]:
    logger = get_dagster_logger()
    spark = context.resources.pyspark

    df = spark.table("retail.raw.stores")

    count = df.count()
    logger.info(f"✅ Read {count} rows from retail.raw.stores")

    return Output(
        value=None,
        metadata={
            "num_records": count,
            "schema": MetadataValue.text(df.schema.json()),
        },
    )


# 🔍 Asset Check 1 : non-vide
@asset_check(asset=stores_icetable)
def check_stores_not_empty(stores_icetable: SparkDataFrame) -> AssetCheckResult:
    count = stores_icetable.count()
    return AssetCheckResult(
        passed=count > 0,
        severity=AssetCheckSeverity.ERROR,  # bloque le downstream si échec
        metadata={"row_count": count},
    )


# 🔍 Asset Check 2 : colonnes requises
@asset_check(asset=stores_icetable)
def check_required_columns(stores_icetable: SparkDataFrame) -> AssetCheckResult:
    required = {"store_id", "name", "city", "country", "surface_m2"}
    actual = set(stores_icetable.columns)
    missing = required - actual
    return AssetCheckResult(
        passed=len(missing) == 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "required_columns": list(required),
            "missing_columns": list(missing),
        },
    )


# 🔍 Asset Check 3 : valeurs saines (ex: surface > 0)
@asset_check(asset=stores_icetable)
def check_surface_positive(stores_icetable: SparkDataFrame) -> AssetCheckResult:
    # Compte les lignes invalides (pushdown Spark → efficace)
    invalid_count = (
        stores_icetable
        .filter(F.col("surface_m2") <= 0)
        .count()
    )
    total = stores_icetable.count()
    valid_ratio = 1.0 if total == 0 else (total - invalid_count) / total

    return AssetCheckResult(
        passed=valid_ratio >= 0.95,  # tolère 5% d'erreurs
        severity=AssetCheckSeverity.WARN,  # ne bloque pas, mais alerte
        metadata={
            "total_rows": total,
            "invalid_rows": invalid_count,
            "valid_ratio": round(valid_ratio, 3),
        },
    )