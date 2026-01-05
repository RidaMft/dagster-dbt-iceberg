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
    required_resource_keys={"minio"},  # ✅ indispensable
)
def raw_products(context: AssetExecutionContext) -> Output[pd.DataFrame]:
    logger = get_dagster_logger()
    run_date = context.partition_key
    fake = get_faker(seed=hash(run_date) % 2_000_000)
    fake.add_provider(RetailProvider)

    products = []
    for i in range(1, 101):
        cat = fake.product_category()
        # ✅ Évite l'erreur d'index [-1] si products est vide (i=0)
        base_cost = products[-1]["cost_price"] * 1.1 if products else 5.0
        cost_price = round(random.uniform(1, 100), 2)
        list_price = round(random.uniform(max(2, base_cost), 200), 2)

        products.append({
            "product_id": i,
            "name": fake.catch_phrase()[:30],
            "category": cat,
            "brand": fake.brand(cat),
            "cost_price": cost_price,
            "list_price": list_price,
        })
    
    df = pd.DataFrame(products)

    # ✅ Utilise la resource minio (pas upload_df_to_minio)
    context.resources.minio.upload_dataframe(df, f"run_date={run_date}/products.parquet")

    logger.info(f"✅ Generated {len(df)} products for {run_date}")
    return Output(
        df,
        metadata={
            "num_rows": len(df),
            "avg_cost_price": round(float(df["cost_price"].mean()), 2),     
            "avg_list_price": round(float(df["list_price"].mean()), 2),     
            "preview": MetadataValue.md(df.head(3).to_markdown()),
        },
    )