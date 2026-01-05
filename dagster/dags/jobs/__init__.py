from dagster import define_asset_job, AssetSelection

daily_raw_job = define_asset_job(
    name="generate_daily_raw_data",
    selection=AssetSelection.keys("minio_buckets") | AssetSelection.groups("raw"),
    description="Génère stores, products, employees, sales et inventory",
)

daily_raw_iceberg_job = define_asset_job(
    name="retrieve_raw_table",
    selection=AssetSelection.groups("Iceberg"),
    description="Récupère stores, products, employees, sales et inventory",
)

initialize_infra_job = define_asset_job(
    name="initialize_infra",
    selection=AssetSelection.groups("infra"),
    description="Crée uniquement les buckets MinIO (idempotent)",
)

inti_pipeline_job = define_asset_job(
    name="retail_init_pipeline",
    selection=(
        AssetSelection.groups("infra")
        | AssetSelection.groups("raw")
        | AssetSelection.keys("ingest_raw_to_iceberg")
        | AssetSelection.groups("Retail")
        | AssetSelection.groups("Transformation")
    ),
    description="Infra → Raw → Iceberg → Retail tables - Transformation",
)

from assets.retail.dbt.dbt import retail_dbt_assets

transformation_pipeline_job = define_asset_job(
    name="retail_transformation_pipeline",
    selection=[retail_dbt_assets],
    description="Dbt retail_dbt_assets",
)

iceberg_maintenance_job = define_asset_job(
    name ="iceberg_maintenance_pipeline",
    selection=(
        AssetSelection.keys("iceberg_maintenance")
    ),
    description="Iceberg Tables Maintenance",
)

test_spark_job = define_asset_job(
    name="test_spark",
    selection=AssetSelection.keys("test_all_infra"),
    description="Teste la connexion à spark-master distant",
)


retail_refresh_job = define_asset_job(
    name="retail_daily_refresh",
    selection=AssetSelection.keys("retail_tables"),
    config={
        "ops": {
            "retail_tables": {
                "config": {"fail_fast": False}
            }
        }
    },
    description="Récupération des tables dans retail.raw",
)

