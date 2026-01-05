# utils/iceberg_utils.py
from pyspark.sql import SparkSession
from typing import Dict, Any
from .config import ICEBERG_CATALOG, ICEBERG_NAMESPACE, BUCKET_RAW


def ensure_namespace(spark: SparkSession, catalog: str = ICEBERG_CATALOG, namespace: str = ICEBERG_NAMESPACE) -> None:
    """Crée le namespace Iceberg si absent."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.default")


def check_namespace_exists(spark: SparkSession, catalog: str = ICEBERG_CATALOG, namespace: str = ICEBERG_NAMESPACE) -> bool:
    """Vérifie qu'un namespace Iceberg existe."""
    try:
        spark.sql(f"USE {catalog}")
        spark.sql(f"SHOW TABLES IN {namespace}").collect()
        return True
    except Exception:
        return False

def ingest_table_to_iceberg(
    spark: SparkSession,
    table_name: str,
    prefix: str,
    bucket_raw: str = "retail-raw",
    catalog: str = "retail",
    namespace: str = "raw",
    mode: str = "append",
    accept_any_schema: bool = True,
) -> Dict[str, Any]:
    """
    Ingeste des données Parquet depuis MinIO vers une table Iceberg.
    
    Args:
        prefix: préfixe MinIO (ex: "run_date=2025-12-01/", "daily/")
        mode: "append" (ajoute) ou "replace" (remplace toute la table)
    """
    try:
        # 🔹 Lecture depuis MinIO
        path = f"s3a://{bucket_raw}/{prefix}/{table_name}.parquet"
        df = spark.read.parquet(path)
        new_rows = df.count()
        
        if new_rows == 0:
            return {"status": "skipped", "reason": "no data to ingest"}

        full_table_name = f"{catalog}.{namespace}.{table_name}"
        
        writer = (
            df.writeTo(full_table_name)
            .using("iceberg")
            .option("format-version", "2")
            .option("mergeSchema", "true")
        )
        
        # 🔹 Ajout de l'option conditionnelle
        if accept_any_schema:
            writer = writer.option("write.spark.accept-any-schema", "true")
        
        # 🔹 Vérification d'existence → choix du mode d'écriture
        if table_exists(spark, catalog, namespace, table_name):
            # Table existe → append
            writer.append()
        else:
            # Première ingestion → create
            writer.create()

        total_rows = spark.table(full_table_name).count()
        return {
            "status": "success",
            "mode": "create" if not table_exists(spark, catalog, namespace, table_name) else "append",
            "new_rows": new_rows,
            "total_rows": total_rows,
            "path": path,
        }
        
    except Exception as e:
        return {
            "status": "error",
            "error": str(e),
            "mode": mode,
            "path": f"s3a://{bucket_raw}/{prefix}{table_name}.parquet",
        }

def table_exists(spark: SparkSession, catalog: str, namespace: str, table_name: str) -> bool:
    """Vérifie qu'une table Iceberg existe."""
    try:
        spark.sql(f"DESCRIBE TABLE {catalog}.{namespace}.{table_name}")
        return True
    except Exception:
        return False