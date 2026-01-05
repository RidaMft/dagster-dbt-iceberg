from dagster import (
    asset,
    DailyPartitionsDefinition,
    AssetExecutionContext,
    Output,
    MetadataValue,
    get_dagster_logger,
)
import pandas as pd
import random
from utils import get_faker, RetailProvider
from assets.infra.minio_buckets import minio_buckets


# Partitions
daily_partitions = DailyPartitionsDefinition(start_date="2025-11-28")

@asset(
    partitions_def=daily_partitions,
    group_name="raw",
    compute_kind="python",
    deps=[minio_buckets],
    required_resource_keys={"minio"},
)
def raw_stores(context: AssetExecutionContext) -> Output[pd.DataFrame]:
    logger = get_dagster_logger()
    run_date = context.partition_key
    fake = get_faker(seed=hash(run_date) % 1_000_000)
    fake.add_provider(RetailProvider)

    stores = [
        {
            "store_id": i,
            "name": f"Magasin {fake.city()}",
            "city": fake.city(),
            "country": "France",
            "opening_date": fake.date_this_decade().isoformat(),  
            "surface_m2": random.randint(200, 5000),
        }
        for i in range(1, 11)
    ]
    df = pd.DataFrame(stores)

    # ✅ Utilise la resource minio
    context.resources.minio.upload_dataframe(df, f"run_date={run_date}/stores.parquet")

    avg_surface = int(df["surface_m2"].mean())
    logger.info(f"✅ Generated {len(df)} stores (avg {avg_surface} m²) for {run_date}")

    return Output(
        df,
        metadata={
            "num_rows": len(df),
            "avg_surface_m2": avg_surface,
            "min_surface_m2": int(df["surface_m2"].min()),
            "max_surface_m2": int(df["surface_m2"].max()),
            "preview": MetadataValue.md(df.head(3).to_markdown()),
        },
    )