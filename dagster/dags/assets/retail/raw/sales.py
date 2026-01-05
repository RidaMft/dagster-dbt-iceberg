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
def raw_sales(
    context: AssetExecutionContext,
    raw_products: pd.DataFrame,
    raw_stores: pd.DataFrame,
    raw_employees: pd.DataFrame,
) -> Output[pd.DataFrame]:
    logger = get_dagster_logger()
    run_date = context.partition_key
    run_date_obj = date.fromisoformat(run_date)
    fake = get_faker(seed=hash(run_date) % 4_000_000)
    fake.add_provider(RetailProvider)

    if raw_products.empty:
        raise ValueError("raw_products is empty — cannot generate sales")
    if raw_stores.empty:
        raise ValueError("raw_stores is empty — cannot generate sales")
    if raw_employees.empty:
        raise ValueError("raw_employees is empty — cannot generate sales")

    products_list = raw_products.to_dict("records")
    employees_list = raw_employees.to_dict("records")
    store_ids = raw_stores["store_id"].tolist()

    sales = []
    for day_offset in range(7):
        sale_date = run_date_obj + timedelta(days=day_offset)
        daily_volume = 300 if day_offset in [4, 5, 6] else 150

        for _ in range(daily_volume):
            p = random.choice(products_list)
            store_id = random.choice(store_ids)
            eligible_emps = [e for e in employees_list if e["store_id"] == store_id]
            emp = random.choice(eligible_emps) if eligible_emps else employees_list[0]

            base_discount = 0.15 if day_offset in [4, 5, 6] else 0.0
            cost_ratio = (
                random.uniform(0.85, 0.95)
                if p["category"] == "Épicerie"
                else random.uniform(0.4, 0.7)
            )
            is_novice = emp["job_title"] in ["Vendeur", "Caissier"]
            price_ratio = (
                random.uniform(cost_ratio * 0.7, cost_ratio)
                if is_novice and random.random() < 0.2
                else random.uniform(cost_ratio, 1.0)
            )
            unit_price = round(p["list_price"] * (1 - base_discount) * price_ratio, 2)
            quantity = random.choices([1, 2, 3, 4], weights=[60, 25, 10, 5])[0]

            sales.append({
                "sale_id": len(sales) + 1,
                "store_id": store_id,
                "product_id": p["product_id"],
                "employee_id": emp["employee_id"],
                "quantity": quantity,
                "unit_price": unit_price,
                "sale_date": sale_date.isoformat(), 
            })

    df = pd.DataFrame(sales)
    context.resources.minio.upload_dataframe(df, f"run_date={run_date}/sales.parquet")

    total_revenue = round((df["quantity"] * df["unit_price"]).sum(), 2)
    logger.info(f"✅ Generated {len(df)} sales ({total_revenue}€) for {run_date}")

    return Output(
        df,
        metadata={
            "num_rows": int(len(df)),
            "date_range": f"{df['sale_date'].min()} → {df['sale_date'].max()}",
            "total_revenue": float(total_revenue),  
            "avg_ticket": float(round(total_revenue / len(df), 2)) if len(df) > 0 else 0.0,  
            "preview": MetadataValue.md(df.head(3).to_markdown()),
        },
    )