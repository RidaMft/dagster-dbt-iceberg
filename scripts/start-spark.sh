#!/bin/bash
echo "🚀 Démarrage Spark..."

start-master.sh -p 7077 &
start-history-server.sh &
start-thriftserver.sh \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog \
  --conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.spark_catalog.type=nessie \
  --conf spark.sql.catalog.spark_catalog.uri=http://nessie:19120/api/v1 \
  --conf spark.sql.catalog.spark_catalog.warehouse=s3a://retail-lakehouse/ \
  --conf spark.sql.catalog.spark_catalog.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.spark_catalog.s3.path-style-access=true \
  --conf spark.sql.catalog.retail=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.retail.type=nessie \
  --conf spark.sql.catalog.retail.uri=http://nessie:19120/api/v1 \
  --conf spark.sql.catalog.retail.warehouse=s3a://retail-lakehouse/ \
  --conf spark.sql.catalog.retail.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.retail.s3.path-style-access=true \
  --conf spark.hadoop.fs.s3a.access.key=minio \
  --conf spark.hadoop.fs.s3a.secret.key=minio123 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.sql.defaultCatalog=retail \
  --driver-java-options '-Dderby.system.home=/tmp/derby' &

echo "⏳ Attente Thrift..."
timeout 60 bash -c 'until (echo > /dev/tcp/localhost/10000) 2>/dev/null; do sleep 1; done'

echo "✅ Lancement de Jupyter"
exec notebook