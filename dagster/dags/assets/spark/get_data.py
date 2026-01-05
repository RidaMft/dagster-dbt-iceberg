from dagster import (
    asset,
    AssetExecutionContext,
    get_dagster_logger,
    Output,
    MetadataValue,
    Config,
)

class TableLoaderConfig(Config):
    table_name: str  
    namespace: str = "raw"
    catalog: str = "retail"
    
@asset(
    group_name="Retail",
    compute_kind="Spark",
    tags={"action": "data_extraction"},
    deps=["ingest_raw_to_iceberg"],
    required_resource_keys={"pyspark", "retail_config"},
)
def get_table(context: AssetExecutionContext, config: TableLoaderConfig) -> Output[None]:
    logger = get_dagster_logger()
    spark = context.resources.pyspark
    
    df = spark.table(f"{config.catalog}.{config.namespace}.{config.table_name}")

    count = df.count()
    logger.info(f"✅ Read {count} rows from {config.catalog}.{config.namespace}.{config.table_name}")
    return Output(
        value=None,
        metadata={
            "num_records": count,
            "schema": MetadataValue.text(df.schema.json()),
            "table":f"{config.catalog}.{config.namespace}.{config.table_name}",
        },
    )
