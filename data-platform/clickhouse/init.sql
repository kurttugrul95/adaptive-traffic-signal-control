-- ClickHouse tablolari. Alan adlari ve tipleri: contracts/messages.md (Surum 1).
-- Veritabani adi bu dosyada yazmaz; istemci --database ile secer (CLICKHOUSE_DB).
-- IF NOT EXISTS: dosya tekrar calistirilirsa mevcut veriye dokunmaz.

-- Mesaj 1: ham olcum (traffic.measurements)
CREATE TABLE IF NOT EXISTS measurements
(
    schema_version   UInt8,
    run_id           LowCardinality(String),
    scenario         LowCardinality(String),
    control_mode     LowCardinality(String),
    intersection_id  LowCardinality(String),
    lane_id          String,
    sim_time_s       Float64,
    vehicle_count    UInt32,
    queue_length     UInt32,
    waiting_time_s   Float64,
    mean_speed_mps   Float64,
    occupancy        Float64,
    current_plan_id  LowCardinality(String),
    event_ts_ms      Int64,
    event_time       DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(event_ts_ms, 'UTC')
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, sim_time_s, lane_id);

-- Mesaj 2: pencere gostergesi (traffic.indicators)
CREATE TABLE IF NOT EXISTS indicators
(
    schema_version      UInt8,
    run_id              LowCardinality(String),
    scenario            LowCardinality(String),
    control_mode        LowCardinality(String),
    intersection_id     LowCardinality(String),
    window_start_sim_s  Float64,
    window_end_sim_s    Float64,
    avg_queue_length    Float64,
    avg_waiting_time_s  Float64,
    avg_speed_mps       Float64,
    avg_occupancy       Float64,
    vehicle_count       Float64,
    max_event_ts_ms     Int64,
    produced_ts_ms      Int64,
    -- Spark isleme suresi (sozlesme bolum 7)
    spark_latency_ms    Int64 MATERIALIZED produced_ts_ms - max_event_ts_ms
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, window_start_sim_s);

-- Mesaj 3: karar (traffic.decisions)
CREATE TABLE IF NOT EXISTS decisions
(
    schema_version         UInt8,
    run_id                 LowCardinality(String),
    scenario               LowCardinality(String),
    control_mode           LowCardinality(String),
    intersection_id        LowCardinality(String),
    sim_time_s             Float64,
    decision               LowCardinality(String),
    from_plan_id           LowCardinality(String),
    to_plan_id             LowCardinality(String),
    density_level          LowCardinality(String),
    reason                 String,
    source_max_event_ts_ms Int64,
    applied_ts_ms          Nullable(Int64),
    -- Uctan uca gecikme (sozlesme bolum 7); keep kararlarinda NULL
    end_to_end_latency_ms  Nullable(Int64) MATERIALIZED applied_ts_ms - source_max_event_ts_ms
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, sim_time_s);
