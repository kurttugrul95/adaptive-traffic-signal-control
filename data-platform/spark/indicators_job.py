"""Spark isi. Adim 1: Kafka'daki olcum mesajlarini okuyup ekrana yazar.

Sonraki adimlarda pencere hesabi ve yazma eklenecek.
Topic adi ve Kafka adresi ortam degiskenlerinden gelir (config/platform.env).
"""
import os

from pyspark.sql import SparkSession

bootstrap = os.environ["KAFKA_BOOTSTRAP_INTERNAL"]
topic = os.environ["TOPIC_MEASUREMENTS"]

spark = SparkSession.builder.appName("indicators_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .load()
)

# Kafka key ve value ikili (binary) gelir; yazi (string) yapiyoruz.
messages = raw.selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")

query = (
    messages.writeStream.format("console")
    .option("truncate", "false")
    .outputMode("append")
    .start()
)
query.awaitTermination()
