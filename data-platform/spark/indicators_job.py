"""Spark isi. Adim 3: olcumlerden pencere gostergelerini hesaplayip Kafka'ya yazar.

Hesap tanimlari: contracts/messages.md, Mesaj 2.
Topic adi, Kafka adresi ve pencere uzunlugu ortam degiskenlerinden gelir
(config/platform.env). Sonraki adimda sonuc ClickHouse'a da yazilacak.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

bootstrap = os.environ["KAFKA_BOOTSTRAP_INTERNAL"]
topic = os.environ["TOPIC_MEASUREMENTS"]
out_topic = os.environ["TOPIC_INDICATORS"]
window_s = int(os.environ["WINDOW_SECONDS"])
watermark_s = int(os.environ["WATERMARK_SECONDS"])

# Mesaj 1'in alanlari (contracts/messages.md bolum 4)
measurement_schema = StructType([
    StructField("schema_version", IntegerType()),
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("control_mode", StringType()),
    StructField("intersection_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("sim_time_s", DoubleType()),
    StructField("vehicle_count", IntegerType()),
    StructField("queue_length", IntegerType()),
    StructField("waiting_time_s", DoubleType()),
    StructField("mean_speed_mps", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("current_plan_id", StringType()),
    StructField("event_ts_ms", LongType()),
])

spark = SparkSession.builder.appName("indicators_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .load()
)

# Kafka value ikili gelir: yaziya cevirip JSON'u alanlara ayiriyoruz.
m = (
    raw.select(F.from_json(F.col("value").cast("string"), measurement_schema).alias("j"))
    .select("j.*")
    .where(F.col("run_id").isNotNull())
)

# Pencereler simulasyon saatine (sim_time_s) gore acilir, gercek saate gore degil.
# sim_time_s saniye olarak zaman damgasina cevrilir; yalniz pencere sinirlari icin kullanilir.
# Pencere, simulasyon saati watermark_s saniye ilerleyince kapanir ve bir kez yazilir.
m = m.withColumn("sim_ts", F.col("sim_time_s").cast("timestamp")).withWatermark("sim_ts", f"{watermark_s} seconds")

keys = ["run_id", "scenario", "control_mode", "intersection_id"]

agg = (
    m.groupBy(*keys, F.window("sim_ts", f"{window_s} seconds").alias("w"))
    .agg(
        # "Olcum aninda tum seritlerin toplami, sonra pencere ortalamasi" =
        # (tum satirlarin toplami) / (pencerede kac farkli olcum ani var).
        F.approx_count_distinct("sim_time_s", 0.01).alias("n_instants"),
        F.sum("queue_length").alias("sum_queue"),
        F.sum("waiting_time_s").alias("sum_wait"),
        F.sum("vehicle_count").alias("sum_vehicles"),
        F.sum(F.col("mean_speed_mps") * F.col("vehicle_count")).alias("sum_speed_x_vehicles"),
        F.avg("occupancy").alias("avg_occupancy"),
        F.max("event_ts_ms").alias("max_event_ts_ms"),
    )
)

indicators = agg.select(
    F.lit(1).alias("schema_version"),
    *keys,
    F.col("w.start").cast("double").alias("window_start_sim_s"),
    F.col("w.end").cast("double").alias("window_end_sim_s"),
    (F.col("sum_queue") / F.col("n_instants")).alias("avg_queue_length"),
    (F.col("sum_wait") / F.col("n_instants")).alias("avg_waiting_time_s"),
    # Hiz, arac sayisiyla agirliklandirilir; arac yoksa hiz tanimsiz (null).
    F.when(F.col("sum_vehicles") > 0, F.col("sum_speed_x_vehicles") / F.col("sum_vehicles")).alias("avg_speed_mps"),
    "avg_occupancy",
    (F.col("sum_vehicles") / F.col("n_instants")).alias("vehicle_count"),
    "max_event_ts_ms",
    F.expr("unix_millis(current_timestamp())").alias("produced_ts_ms"),
)

# "append": pencere kapaninca kesin sonucu bir kez yazar (ayni pencere tekrarlanmaz).
# Key = intersection_id (contracts/messages.md bolum 1). Bos (null) alanlar da acikca yazilir.
out = indicators.select(
    F.col("intersection_id").alias("key"),
    F.to_json(
        F.struct(*[F.col(c) for c in indicators.columns]),
        {"ignoreNullFields": "false"},
    ).alias("value"),
)

query = (
    out.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("topic", out_topic)
    .option("checkpointLocation", "/tmp/checkpoints/indicators")
    .outputMode("append")
    .start()
)
query.awaitTermination()
