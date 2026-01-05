from dagster import Definitions, EnvVar

from schedules import my_job_schedule 

from assets.spark.stores import stores_icetable
from assets.infra.minio_buckets import minio_buckets
from assets.iceberg.maintenance import iceberg_maintenance

from assets.retail.raw.employees import raw_employees
from assets.retail.raw.sales import raw_sales
from assets.retail.raw.stores import raw_stores
from assets.retail.raw.products import raw_products
from assets.retail.raw.inventory import raw_inventory
from assets.retail.iceberg.ingest_raw import ingest_raw_to_iceberg
from assets.retail.iceberg.get_retail_tables import retail_tables
from assets.retail.iceberg.loader import table_loader
from assets.retail.dbt.dbt import (
    retail_dbt_assets,
    dbt_run_full_refresh_asset,
    dbt_test_asset,
    dbt_resource
)
from assets.test.test_spark import test_all_infra

from jobs import (
        daily_raw_job, 
        daily_raw_iceberg_job, 
        inti_pipeline_job, 
        initialize_infra_job, 
        test_spark_job, 
        iceberg_maintenance_job, 
        daily_raw_iceberg_job, 
        transformation_pipeline_job
)

from resources.minio_resource import minio_resource
from resources.spark_resource import pyspark_resource

import os

all_assets = [
    minio_buckets,
    raw_stores, raw_products, raw_employees, raw_sales, raw_inventory,
    iceberg_maintenance, 
    stores_icetable,
    test_all_infra,
    ingest_raw_to_iceberg, 
    retail_tables, 
    table_loader,
    retail_dbt_assets, 
    dbt_test_asset,
    dbt_run_full_refresh_asset,
]

# Define all jobs
job_definitions = [
    daily_raw_job, 
    daily_raw_iceberg_job, 
    inti_pipeline_job, 
    initialize_infra_job, 
    test_spark_job, 
    iceberg_maintenance_job, 
    daily_raw_iceberg_job,
    transformation_pipeline_job
]

# Define all schedules
schedule_definitions = [
    my_job_schedule,
]


# ✅ Détecte si on est en local (pas de vars d'env définies) → utilise les valeurs par défaut
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "minio")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "minio123")
# 🔑 Configuration dynamique par environnement
DBT_TARGET = EnvVar("DBT_TARGET").get_value("local")  # Défaut: local
from dagster_dbt import DbtCliResource

defs = Definitions(
    assets=all_assets,
    resources={
        "minio": minio_resource.configured({
            "endpoint_url": S3_ENDPOINT_URL,
            "access_key": S3_ACCESS_KEY_ID,
            "secret_key": S3_SECRET_ACCESS_KEY,
            "bucket": "retail-raw",
        }), 
        "pyspark": pyspark_resource,
        "dbt": dbt_resource,
    },
    jobs=job_definitions,
    schedules=schedule_definitions,
)