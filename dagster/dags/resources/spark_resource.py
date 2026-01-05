# resources/pyspark_resource.py
from dagster import resource, get_dagster_logger
from pyspark.sql import SparkSession
import os


@resource(
    description="Spark resource to access to shared Spark configuration with Apache Iceberg, Nessie and Minio")
def pyspark_resource(_):
    """
    Resource PySpark avec support Iceberg + Nessie + MinIO.
    Créée une session FRAÎCHE à chaque utilisation.
    """
    
    logger = get_dagster_logger()
    # 🔑 Config générale
    master_host = os.getenv("SPARK_MASTER_URL", "spark-master")
    master_port = os.getenv("SPARK_MASTER_PORT", "7077")
    master = f"spark://{master_host}:{master_port}"
    logger.info(f"🚀 Spark: mode cluster → {master}")
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "512m")
    network_timeout = os.getenv("SPARK_TIMEOUT", "300s")
    heartbeat_interval = os.getenv("SPARK_HEARTBEAT", "60s")

    # 🔑 MinIO (fallback local)
    s3_endpoint = os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "minio")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")

    # 🔑 Nessie
    nessie_uri = os.getenv("NESSIE_URI", "http://nessie:19120/api/v1")
    
    safe_s3_endpoint = s3_endpoint.replace(s3_access_key, "****").replace(s3_secret_key, "****")
    logger.info(f"✅ Spark config summary:")
    logger.info(f"   • master = {master}")
    logger.info(f"   • driver memory = {driver_memory}")
    logger.info(f"   • Nessie URI = {nessie_uri}")
    logger.info(f"   • S3 endpoint = {safe_s3_endpoint}")
    logger.info(f"   • catalogs = retail, lakehouse")
    return (
        SparkSession.builder
        .appName("dagster-app")
        .master(f"spark://{master_host}:{master_port}")
        
        # 🔹 Spark général
        .config("spark.driver.memory", driver_memory)
        .config("spark.network.timeout", network_timeout)
        .config("spark.executor.heartbeatInterval", heartbeat_interval)
        .config("spark.ui.enabled", "true")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        
        # 🔹 Iceberg + Nessie (catalogue 'retail')
        .config("spark.sql.catalog.retail", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.retail.type", "nessie")
        .config("spark.sql.catalog.retail.uri", nessie_uri)
        .config("spark.sql.catalog.retail.warehouse", "s3a://retail-lakehouse/")
        .config("spark.sql.catalog.retail.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.retail.s3.access-key", s3_access_key)
        .config("spark.sql.catalog.retail.s3.secret-key", s3_secret_key)
        .config("spark.sql.catalog.retail.s3.path-style-access", "true")
        
        # 🔹 Iceberg + Nessie (catalogue 'lakehouse')
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "nessie")
        .config("spark.sql.catalog.lakehouse.uri", nessie_uri)
        .config("spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse/")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.lakehouse.s3.access-key", s3_access_key)
        .config("spark.sql.catalog.lakehouse.s3.secret-key", s3_secret_key)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        
        # 🔹 S3A (MinIO) — fallback global
        .config("spark.hadoop.fs.s3a.access.key", s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.signing-algorithm", "S3SignerType")
        
        .getOrCreate()
    )