from dagster import asset, Config, AssetExecutionContext, Output, MetadataValue, get_dagster_logger
from pydantic import Field

class TableConfig(Config):
    table_name: str = Field(description="Nom de la table à charger (ex: stores, products)")
    namespace: str = Field(default="raw")
    catalog: str = Field(default="retail")

@asset(
    group_name="Loader",
    compute_kind="Spark",
    deps=["ingest_raw_to_iceberg"],
    required_resource_keys={"pyspark"},
)
def table_loader(context: AssetExecutionContext, config: TableConfig) -> Output[None]:
    logger = get_dagster_logger()

    spark = context.resources.pyspark

    # ✅ Nom dynamique de l'asset via metadata (pour lineage)
    table_fqn = f"{config.catalog}.{config.namespace}.{config.table_name}"
    asset_key = f"{config.table_name}_table"  # ← utilisé pour le nom affiché

    try:
        df = spark.table(table_fqn)
        count = df.count()
        logger.info(f"✅ Read {count} rows from {table_fqn}")

        return Output(
            value=None,
            metadata={
                "num_records": count,
                "schema": MetadataValue.text(df.schema.json()),
                "table_fqn": table_fqn,
                # 🔑 Astuce : indique à Dagster que cet asset représente logiquement une autre clé
                "dagster/asset_key": [config.table_name],  # ← rend l'asset identifiable comme `stores`
            },
        )
    except Exception as e:
        logger.error(f"❌ Failed on {table_fqn}: {e}")
        raise