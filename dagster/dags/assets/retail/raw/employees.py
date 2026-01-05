from dagster import asset, DailyPartitionsDefinition, AssetExecutionContext, Output, MetadataValue, get_dagster_logger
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
def raw_employees(
    context: AssetExecutionContext,
    raw_stores: pd.DataFrame,
) -> Output[pd.DataFrame]:
    logger = get_dagster_logger()
    run_date = context.partition_key
    fake = get_faker(seed=hash(run_date) % 3_000_000)
    fake.add_provider(RetailProvider)

    # ✅ Protection contre raw_stores vide
    if raw_stores.empty:
        raise ValueError("raw_stores is empty — cannot generate employees without stores")

    store_ids = raw_stores["store_id"].tolist()
    employees = []
    for i in range(1, 31):
        store_id = random.choice(store_ids)  # ✅ maintenant safe
        employees.append({
            "employee_id": i,
            "store_id": store_id,
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "hire_date": fake.date_between(start_date="-3y", end_date="today").isoformat(),
            "job_title": random.choice(["Vendeur", "Caissier", "Chef de rayon", "Responsable magasin"]),
        })
    df = pd.DataFrame(employees)

    context.resources.minio.upload_dataframe(df, f"run_date={run_date}/employees.parquet")

    logger.info(f"✅ Generated {len(df)} employees for {run_date} across {len(store_ids)} stores")
    return Output(
        df,
        metadata={
            "num_rows": int(len(df)),     
            "num_stores": int(len(store_ids)),
            "preview": MetadataValue.md(df.head(3).to_markdown()),
        },
    )