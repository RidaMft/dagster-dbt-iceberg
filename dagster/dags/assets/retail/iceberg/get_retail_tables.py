from dagster import (
    multi_asset,
    AssetOut,
    AssetExecutionContext,
    Output,
    AssetCheckResult,
    asset_check,
    AssetCheckSeverity,
    Config,
    AssetKey,
    get_dagster_logger,
)
from pydantic import Field
from pyspark.sql import functions as F
from typing import List
from pyspark.sql.types import StructType

TABLE_NAMES = ["stores", "products", "employees", "sales", "inventory"]


class RetailTableConfig(Config):
    catalog: str = Field(default="retail", description="Nom du catalogue Iceberg")
    namespace: str = Field(default="raw", description="Namespace (ex: raw, curated)")
    sample_frac: float = Field(default=1.0, ge=0.0, le=1.0, description="Fraction d'échantillonnage (0.0–1.0)")
    fail_fast: bool = Field(default=False, description="Si True, arrête à la première erreur. Sinon, continue et log.")


@multi_asset(
    outs={
        table: AssetOut(
            is_required=False,
            key=AssetKey(["retail", "raw", table]),
        )
        for table in TABLE_NAMES
    },
    can_subset=True,
    group_name="Retail",
    compute_kind="Spark",
    required_resource_keys={"pyspark"},
    name="retail_tables",
    deps=["ingest_raw_to_iceberg"],
)
def retail_tables(
    context: AssetExecutionContext,
    config: RetailTableConfig,
):
    """
    Charge les tables retail depuis Iceberg.
    - Tolérant par défaut (continue si une table échoue).
    - Activer `fail_fast=True` pour mode strict (ex: CI/CD).
    """
    spark = context.resources.pyspark
    logger = get_dagster_logger()

    selected_tables: List[str] = list(context.selected_output_names) or TABLE_NAMES

    for table in selected_tables:
        asset_key = AssetKey([config.catalog, config.namespace, table])
        fqn = f"{config.catalog}.{config.namespace}.{table}"
        logger.info(f"📖 Processing asset {asset_key} (FQN: {fqn})")

        try:
            df = spark.table(fqn)
            if config.sample_frac < 1.0:
                df = df.sample(fraction=config.sample_frac)

            count = df.count()
            logger.info(f"✅ {asset_key}: {count} rows loaded")
            schema_dict = {f.name: f.dataType.simpleString() for f in df.schema.fields}

            yield Output(
                value=None,
                output_name=table,
                metadata={
                    "status": "success",
                    "row_count": count,
                    "sample_frac_used": config.sample_frac,
                    "table_fqn": fqn,
                    "schema": schema_dict,
                    "schema_json": df.schema.json(),
                    "columns": len(df.columns),
                },
            )

        except Exception as e:
            error_msg = str(e)
            logger.error(f"❌ Failed to load {asset_key} ({fqn}): {error_msg}")

            # ✅ Yield un Output même en cas d'erreur → pas de crash global
            yield Output(
                value=None,
                output_name=table,
                metadata={
                    "status": "failed",
                    "error": error_msg,
                    "table_fqn": fqn,
                    "row_count": 0,
                    "sample_frac_used": config.sample_frac,
                    "columns": 0,
                },
            )

            if config.fail_fast:
                raise  # Mode strict : arrête tout
            # Sinon, continue avec les autres tables


# ─────────────────────────────────────────────────────
# 🔍 Asset Checks génériques (appliqués à toutes les tables)
# ─────────────────────────────────────────────────────

def _table_check_not_empty(table_name: str, catalog: str = "retail", namespace: str = "raw"):
    asset_key = AssetKey([catalog, namespace, table_name])
    @asset_check(asset=asset_key)
    def check_not_empty(context: AssetExecutionContext) -> AssetCheckResult:
        spark = context.resources.pyspark
        fqn = f"{catalog}.{namespace}.{table_name}"
        try:
            count = spark.table(fqn).count()
            return AssetCheckResult(
                passed=count > 0,
                severity=AssetCheckSeverity.ERROR,
                metadata={"row_count": count},
            )
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                severity=AssetCheckSeverity.ERROR,
                metadata={"error": str(e)},
            )
    return check_not_empty


def _table_check_required_columns(table_name: str, required_cols: List[str], catalog: str = "retail", namespace: str = "raw"):
    asset_key = AssetKey([catalog, namespace, table_name])
    @asset_check(asset=asset_key)
    def check_columns(context: AssetExecutionContext) -> AssetCheckResult:
        spark = context.resources.pyspark
        fqn = f"{catalog}.{namespace}.{table_name}"
        try:
            actual_cols = spark.table(fqn).columns
            missing = set(required_cols) - set(actual_cols)
            return AssetCheckResult(
                passed=len(missing) == 0,
                severity=AssetCheckSeverity.ERROR,
                metadata={
                    "required_columns": required_cols,
                    "missing_columns": list(missing),
                },
            )
        except Exception as e:
            return AssetCheckResult(
                passed=False,
                severity=AssetCheckSeverity.ERROR,
                metadata={"error": str(e)},
            )
    return check_columns


# ✅ Définition des checks
check_stores_not_empty = _table_check_not_empty("stores")
check_stores_columns = _table_check_required_columns("stores", ["store_id", "name", "city", "country", "surface_m2"])

check_products_not_empty = _table_check_not_empty("products")
check_products_columns = _table_check_required_columns("products", ["product_id", "name", "category", "brand", "list_price"])

check_employees_not_empty = _table_check_not_empty("employees")
check_employees_columns = _table_check_required_columns("employees", ["employee_id", "store_id", "first_name", "last_name", "job_title"])

check_sales_not_empty = _table_check_not_empty("sales")
check_sales_columns = _table_check_required_columns("sales", ["sale_id", "store_id", "product_id", "quantity", "sale_date"])

check_inventory_not_empty = _table_check_not_empty("inventory")
check_inventory_columns = _table_check_required_columns("inventory", ["product_id", "quantity", "last_updated"])


# 🔎 Check métier — toujours attaché à la bonne clé
@asset_check(asset=AssetKey(["retail", "raw", "stores"]))
def check_stores_surface_positive(context: AssetExecutionContext) -> AssetCheckResult:
    spark = context.resources.pyspark
    df = spark.table("retail.raw.stores")
    invalid = df.filter(F.col("surface_m2") <= 0).count()
    total = df.count()
    valid_ratio = 1.0 if total == 0 else (total - invalid) / total
    return AssetCheckResult(
        passed=valid_ratio >= 0.95,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "total": total,
            "invalid_count": invalid,
            "valid_ratio": round(valid_ratio, 3),
        },
    )


# 🛡️ Bonus : Check sur le statut de chargement (optionnel mais utile)
@asset_check(asset=AssetKey(["retail", "raw", "stores"]))
def check_stores_load_succeeded(context: AssetExecutionContext) -> AssetCheckResult:
    # Récupère les metadata de la dernière matérialisation de cet asset
    materialization = context.instance.get_latest_materialization_event(
        AssetKey(["retail", "raw", "stores"])
    )
    if not materialization:
        return AssetCheckResult(passed=False, severity=AssetCheckSeverity.ERROR, metadata={"reason": "no materialization found"})

    metadata = materialization.asset_materialization.metadata
    status = metadata.get("status", {}).value if metadata.get("status") else "unknown"
    error = metadata.get("error", {}).value if metadata.get("error") else None

    return AssetCheckResult(
        passed=status == "success",
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "load_status": status,
            "error_message": error or "none",
        },
    )