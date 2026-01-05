from dagster import (
    asset,
    DailyPartitionsDefinition,
    AssetExecutionContext,
    Output,
    MetadataValue,
    get_dagster_logger,
)
import pandas as pd
from datetime import date, timedelta
import uuid
import random
from utils import get_faker, RetailProvider
from assets.infra.minio_buckets import minio_buckets


daily_partitions = DailyPartitionsDefinition(start_date="2025-11-28")

@asset(
    partitions_def=daily_partitions,
    group_name="raw",
    compute_kind="python",
    deps=[minio_buckets],
    required_resource_keys={"minio"},  
)
def raw_inventory(
    context: AssetExecutionContext,
    raw_products: pd.DataFrame,
    raw_sales: pd.DataFrame,
) -> Output[pd.DataFrame]:
    logger = get_dagster_logger()  
    run_date = context.partition_key
    run_date_obj = date.fromisoformat(run_date)
    fake = get_faker(seed=hash(run_date) % 5_000_000)
    fake.add_provider(RetailProvider)

    products_list = raw_products.to_dict("records")
    
    # ✅ Correction clé : conversion str → date
    sales_list = []
    for s in raw_sales.to_dict("records"):
        sale_date = s["sale_date"]
        if isinstance(sale_date, str):
            sale_date = date.fromisoformat(sale_date)
        elif hasattr(sale_date, "date"):  # pandas.Timestamp, datetime.datetime
            sale_date = sale_date.date()
        sales_list.append({**s, "sale_date": sale_date})

    inventory = []
    for day_offset in range(8):  # snapshots sur 8 jours
        snapshot_date = run_date_obj + timedelta(days=day_offset - 1)

        for p in products_list:
            base_stock = random.randint(5, 50)
            # ✅ Maintenant safe : sale_date (date) <= snapshot_date (date)
            sold = sum(
                1 for s in sales_list
                if s["product_id"] == p["product_id"] and s["sale_date"] <= snapshot_date
            )
            qty = max(0, base_stock - sold // 2)
            inventory.append({
                "inventory_id": str(uuid.uuid4()),
                "product_id": p["product_id"],
                "quantity": qty,
                "last_updated": snapshot_date.isoformat(), 
            })

    df = pd.DataFrame(inventory)
    context.resources.minio.upload_dataframe(df, f"run_date={run_date}/inventory.parquet")

    logger.info(f"✅ Generated {len(df)} inventory records for {run_date}")
    return Output(
        df,
        metadata={
            "num_rows": int(len(df)),
            "date_range": f"{df['last_updated'].min()} → {df['last_updated'].max()}",
            "zero_stock_count": int((df["quantity"] == 0).sum()),
            "preview": MetadataValue.md(df.head(3).to_markdown()),
        },
    )