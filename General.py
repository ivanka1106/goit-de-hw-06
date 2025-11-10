
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
from pyspark.sql.functions import col, from_json, avg, min, max, when, window, struct, to_json
import os
from configs import kafka_config  # <-- залишаємо, як у тебе

# --- КОНФІГУРАЦІЯ ---
MY_IDENTIFIER = "oleksiy"
INPUT_TOPIC = f"building_sensors_{MY_IDENTIFIER}"
OUTPUT_TOPIC = f"iot_alerts_{MY_IDENTIFIER}"
ALERT_CONDITIONS_PATH = "DZ_SparkStream_Gemini/alerts_conditions.csv"

# нові, унікальні checkpoint-и
CHECKPOINT_KAFKA = f"/tmp/checkpoints/{MY_IDENTIFIER}_iot_alerts_v2"
CHECKPOINT_CONSOLE = f"/tmp/checkpoints/{MY_IDENTIFIER}_iot_alerts_console_v2"

# Вікна
WINDOW_DURATION = "1 minute"
SLIDING_INTERVAL = "30 seconds"
WATERMARK_DURATION = "10 seconds"

# --- Spark Packages ---
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages '
    'org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,'
    'org.apache.spark:spark-token-provider-kafka-0-10_2.13:4.0.1 '
    'pyspark-shell'
)

# --- 1. Створення SparkSession ---
spark = (
    SparkSession.builder
    .appName(f"IoTAlertStream_{MY_IDENTIFIER}")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# --- 2. Схеми ---
INPUT_JSON_SCHEMA = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True)
])

ALERTS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("humidity_min", DoubleType(), True),
    StructField("humidity_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("code", StringType(), True),
    StructField("message", StringType(), True)
])

# --- 3. Завантаження умов ---
alerts_df = (
    spark.read.option("header", True)
    .schema(ALERTS_SCHEMA)
    .csv(ALERT_CONDITIONS_PATH)
)

# Заміна -999 на NULL
alerts_df = (
    alerts_df
    .withColumn("temperature_min", when(col("temperature_min") == -999, None).otherwise(col("temperature_min")))
    .withColumn("temperature_max", when(col("temperature_max") == -999, None).otherwise(col("temperature_max")))
    .withColumn("humidity_min", when(col("humidity_min") == -999, None).otherwise(col("humidity_min")))
    .withColumn("humidity_max", when(col("humidity_max") == -999, None).otherwise(col("humidity_max")))
)

# --- 4. Потік із Kafka ---
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0])
    .option("kafka.security.protocol", "SASL_PLAINTEXT")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option(
        "kafka.sasl.jaas.config",
        f"org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username='{kafka_config['username']}' password='{kafka_config['password']}';"
    )
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# --- 5. Десеріалізація ---
clean_df = (
    df_kafka.selectExpr("CAST(value AS STRING) AS json_value")
    .withColumn("data", from_json(col("json_value"), INPUT_JSON_SCHEMA))
    .select("data.*")
    .withColumn("timestamp", col("timestamp").cast(TimestampType()))
)

# --- 6. Агрегація ---
watermarked_df = clean_df.withWatermark("timestamp", WATERMARK_DURATION)

windowed_avg_df = (
    watermarked_df
    .groupBy(window(col("timestamp"), WINDOW_DURATION, SLIDING_INTERVAL), col("sensor_id"))
    .agg(
        avg("temperature").alias("avg_temperature"),
        avg("humidity").alias("avg_humidity"),
        min("timestamp").alias("window_start"),
        max("timestamp").alias("window_end")
    )
)

# --- 7. Перевірка алертів ---
alert_check_df = windowed_avg_df.crossJoin(alerts_df)

is_alert_condition = (
    (col("temperature_max").isNotNull() & (col("avg_temperature") > col("temperature_max"))) |
    (col("temperature_min").isNotNull() & (col("avg_temperature") < col("temperature_min"))) |
    (col("humidity_max").isNotNull() & (col("avg_humidity") > col("humidity_max"))) |
    (col("humidity_min").isNotNull() & (col("avg_humidity") < col("humidity_min")))
)

alerts_filtered = alert_check_df.filter(is_alert_condition)

# --- 8. Формування повідомлення ---
final_alerts_df = (
    alerts_filtered.select(
        col("sensor_id").cast("string").alias("key"),
        to_json(struct(
            col("code").alias("alert_code"),
            col("message").alias("alert_message"),
            col("sensor_id"),
            col("avg_temperature"),
            col("avg_humidity"),
            col("window_start").cast("string"),
            col("window_end").cast("string")
        )).alias("value")
    )
)

# --- 9. Потік 1: Kafka Sink ---
kafka_query = (
    final_alerts_df.writeStream
    .trigger(processingTime="10 seconds")
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0])
    .option("topic", OUTPUT_TOPIC)
    .option("kafka.security.protocol", "SASL_PLAINTEXT")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option(
        "kafka.sasl.jaas.config",
        f"org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username='{kafka_config['username']}' password='{kafka_config['password']}';"
    )
    .option("checkpointLocation", CHECKPOINT_KAFKA)
    .outputMode("append")
    .start()
)

# --- 10. Потік 2: Console Sink ---
console_query = (
    final_alerts_df.writeStream
    .trigger(processingTime="10 seconds")
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .option("checkpointLocation", CHECKPOINT_CONSOLE)
    .start()
)

# --- 11. Очікування завершення ---
spark.streams.awaitAnyTermination()
