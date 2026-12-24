"""Spark isi: (1) ham olcumleri ClickHouse'a yazar, (2) pencere gostergelerini hesaplayip
Kafka ve ClickHouse'a yazar, (3) karar mesajlarini ClickHouse'a yazar.

Hesap tanimlari: contracts/messages.md, Mesaj 2.
Topic adi, Kafka adresi ve pencere uzunlugu ortam degiskenlerinden gelir
(config/platform.env). ClickHouse parolasi data-platform/.env dosyasindan gelir.
"""
import os
import urllib.parse
import urllib.request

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
decisions_topic = os.environ["TOPIC_DECISIONS"]
window_s = int(os.environ["WINDOW_SECONDS"])
watermark_s = int(os.environ["WATERMARK_SECONDS"])

ch_host = os.environ["CLICKHOUSE_HOST"]
ch_port = os.environ["CLICKHOUSE_HTTP_PORT_INTERNAL"]
ch_db = os.environ["CLICKHOUSE_DB"]
ch_user = os.environ["CLICKHOUSE_USER"]
ch_password = os.environ["CLICKHOUSE_PASSWORD"]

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

# Mesaj 3'un alanlari (contracts/messages.md bolum 6)
decision_schema = StructType([
    StructField("schema_version", IntegerType()),
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("control_mode", StringType()),
    StructField("intersection_id", StringType()),
    StructField("sim_time_s", DoubleType()),
    StructField("decision", StringType()),
    StructField("from_plan_id", StringType()),
    StructField("to_plan_id", StringType()),
    StructField("density_level", StringType()),
    StructField("reason", StringType()),
    StructField("source_max_event_ts_ms", LongType()),
    StructField("applied_ts_ms", LongType()),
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
parsed = (
    raw.select(F.from_json(F.col("value").cast("string"), measurement_schema).alias("j"))
    .select("j.*")
    .where(F.col("run_id").isNotNull())
)
m = parsed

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

def insert_clickhouse(table, json_lines):
    """Satirlari ClickHouse'un HTTP arayuzuyle ekler. Hata olursa istisna firlatir (is durur)."""
    if not json_lines:
        return
    query = urllib.parse.quote(f"INSERT INTO {table} FORMAT JSONEachRow")
    url = f"http://{ch_host}:{ch_port}/?database={ch_db}&query={query}"
    req = urllib.request.Request(
        url,
        data="\n".join(json_lines).encode("utf-8"),
        headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_password},
    )
    urllib.request.urlopen(req, timeout=30).read()


def write_batch(batch_df, batch_id):
    """Kapanan pencereleri hem Kafka'ya hem ClickHouse'a yazar (ayni sonuc, ayni produced_ts_ms)."""
    batch_df.persist()
    try:
        if batch_df.isEmpty():
            return
        # Kafka: key = intersection_id (contracts/messages.md bolum 1). Bos alanlar acikca yazilir.
        (
            batch_df.select(
                F.col("intersection_id").alias("key"),
                F.to_json(
                    F.struct(*[F.col(c) for c in batch_df.columns]),
                    {"ignoreNullFields": "false"},
                ).alias("value"),
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", out_topic)
            .save()
        )
        # ClickHouse: indicators tablosu
        insert_clickhouse("indicators", batch_df.toJSON().collect())
    finally:
        batch_df.unpersist()


def write_measurements(batch_df, batch_id):
    """Ham olcumleri (Mesaj 1) ClickHouse measurements tablosuna oldugu gibi yazar."""
    insert_clickhouse("measurements", batch_df.toJSON().collect())


# Kol 1: ham olcumler -> ClickHouse measurements
raw_query = (
    parsed.writeStream.foreachBatch(write_measurements)
    .option("checkpointLocation", "/tmp/checkpoints/measurements")
    .outputMode("append")
    .start()
)

# Kol 2: "append": pencere kapaninca kesin sonucu bir kez yazar (ayni pencere tekrarlanmaz).
indicators_query = (
    indicators.writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/indicators")
    .outputMode("append")
    .start()
)

def write_decisions(batch_df, batch_id):
    """Karar mesajlarini (Mesaj 3) ClickHouse decisions tablosuna yazar.
    applied_ts_ms bos (null) ise alan hic gonderilmez, tabloda NULL kalir."""
    insert_clickhouse("decisions", batch_df.toJSON().collect())


# Kol 3: kararlar -> ClickHouse decisions
decisions_raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", decisions_topic)
    .option("startingOffsets", "earliest")
    .load()
)
decisions = (
    decisions_raw.select(F.from_json(F.col("value").cast("string"), decision_schema).alias("j"))
    .select("j.*")
    .where(F.col("run_id").isNotNull())
)
decisions_query = (
    decisions.writeStream.foreachBatch(write_decisions)
    .option("checkpointLocation", "/tmp/checkpoints/decisions")
    .outputMode("append")
    .start()
)

spark.streams.awaitAnyTermination()
