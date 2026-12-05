from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("TempMediaVentana").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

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

# 2. Deserializar y convertir el timestamp del sensor en TIEMPO DEL EVENTO
alertas = (df_kafka
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")))

# 3. Temperatura media por sensor en ventana deslizante (30 s, se desliza cada 10 s)
resultado = (alertas
    .withWatermark("event_time", "30 seconds")          # tolera eventos con hasta 30 s de retraso
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media")))

# 4. Mostrar en consola solo las filas que cambian
query = (resultado.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)        # para que la columna window se vea completa
    .trigger(processingTime="10 seconds")
    .start())

query.awaitTermination()