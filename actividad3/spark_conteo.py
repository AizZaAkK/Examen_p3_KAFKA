from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("ConteoAlertasPorSensor").getOrCreate()
spark.sparkContext.setLogLevel("WARN")   # menos ruido en consola

# Estructura del JSON que viene en cada mensaje de Kafka
esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1. Leer el topic como un stream
df_kafka = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker-1:29092")   # listener interno de Docker
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "earliest")
    .load())

# 2. value llega en bytes -> texto -> columnas
alertas = (df_kafka
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*"))

# 3. Agregación: número de alertas por sensor
conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")

# 4. Mostrar la tabla completa cada 5 segundos
query = (conteo.writeStream
    .outputMode("complete")
    .format("console")
    .trigger(processingTime="5 seconds")
    .start())

query.awaitTermination()