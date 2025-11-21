CREATE DATABASE IF NOT EXISTS fraud;
USE fraud;

DROP TABLE IF EXISTS train_queue;

CREATE TABLE train_queue (
    transaction_time String,
    merch String,
    cat_id String,
    amount Float64,
    name_1 String,
    name_2 String,
    gender String,
    street String,
    one_city String,
    us_state String,
    post_code UInt32,
    lat Float64,
    lon Float64,
    population_city UInt32,
    jobs String,
    merchant_lat Float64,
    merchant_lon Float64,
    target UInt8
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list    = 'kafka:29092',
    kafka_topic_list     = 'fraud_train',
    kafka_group_name     = 'ch_train_consumer_v3',
    kafka_format         = 'JSONEachRow',
    kafka_num_consumers  = 3;

DROP TABLE IF EXISTS train;

CREATE TABLE train (
    transaction_time DateTime CODEC(ZSTD),
    merch            LowCardinality(String) CODEC(ZSTD),
    cat_id           LowCardinality(String) CODEC(ZSTD),
    amount           Float64 CODEC(ZSTD),
    name_1           LowCardinality(String) CODEC(ZSTD),
    name_2           LowCardinality(String) CODEC(ZSTD),
    gender           LowCardinality(String),
    street           String CODEC(ZSTD),
    one_city         LowCardinality(String) CODEC(ZSTD),
    us_state         FixedString(2),
    post_code        UInt32,
    lat              Float64 CODEC(ZSTD),
    lon              Float64 CODEC(ZSTD),
    population_city  UInt32,
    jobs             LowCardinality(String) CODEC(ZSTD),
    merchant_lat     Float64 CODEC(ZSTD),
    merchant_lon     Float64 CODEC(ZSTD),
    target           UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(transaction_time)
ORDER BY (us_state, amount, transaction_time);

DROP TABLE IF EXISTS train_mv;

CREATE MATERIALIZED VIEW train_mv
TO train
AS
SELECT
    parseDateTimeBestEffort(transaction_time) AS transaction_time,
    merch,
    cat_id,
    amount,
    name_1,
    name_2,
    gender,
    street,
    one_city,
    CAST(us_state AS FixedString(2)) AS us_state,
    post_code,
    lat,
    lon,
    population_city,
    jobs,
    merchant_lat,
    merchant_lon,
    target
FROM train_queue;
