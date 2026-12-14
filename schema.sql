CREATE DATABASE IF NOT EXISTS `{db_name}`;

CREATE TABLE IF NOT EXISTS `{db_name}`.`{table_name}`
(
    `ts` DateTime DEFAULT 0 CODEC(DoubleDelta, LZ4),
    `te` DateTime DEFAULT 0 CODEC(DoubleDelta, LZ4),
    `sa` IPv4 CODEC(ZSTD(3)),
    `da` IPv4 CODEC(ZSTD(3)),
    `sp` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
    `dp` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
    `pr` UInt8 CODEC(T64, ZSTD(1)),
    `ipkt` UInt64 CODEC(T64, ZSTD(1)),
    `ibyt` UInt64 CODEC(T64, ZSTD(1)),
    `nsa` IPv4 CODEC(ZSTD(3)),
    `in` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
    `out` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
    `exid` UInt16 DEFAULT 0,
    `flowsrc` UInt16 DEFAULT 0,
    INDEX idx_nsa nsa TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
PRIMARY KEY (ts, te, sa, da, dp)
ORDER BY (ts, te, sa, da, dp, sp)
TTL te + toIntervalDay({ttl_days})
SETTINGS
    index_granularity = 8192,
    min_age_to_force_merge_seconds = 172800,
    min_age_to_force_merge_on_partition_only = 1;




-- CREATE DATABASE IF NOT EXISTS `{db_name}`;
--
-- CREATE TABLE IF NOT EXISTS `{db_name}`.`{table_name}`
-- (
--     `ts` DateTime DEFAULT 0 CODEC(DoubleDelta, LZ4),
--     `te` DateTime DEFAULT 0 CODEC(DoubleDelta, LZ4),
--     `sa` IPv4 CODEC(ZSTD(3)),
--     `da` IPv4 CODEC(ZSTD(3)),
--     `sp` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
--     `dp` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
--     `pr` UInt8 CODEC(T64, ZSTD(1)),
--     `ipkt` UInt64 CODEC(T64, ZSTD(1)),
--     `ibyt` UInt64 CODEC(T64, ZSTD(1)),
--     `nsa` IPv4 CODEC(ZSTD(3)),
--     `in` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
--     `out` UInt16 DEFAULT 0 CODEC(T64, ZSTD(1)),
--     `exid` UInt16 DEFAULT 0,
--     `flowsrc` UInt16 DEFAULT 0,
--     INDEX idx_nsa nsa TYPE bloom_filter(0.01) GRANULARITY 1
-- )
-- ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table_name}', 'replica_8tb')
-- PARTITION BY toYYYYMMDD(ts)
-- PRIMARY KEY (ts, te, sa, da, dp)
-- ORDER BY (ts, te, sa, da, dp, sp)
-- TTL te + toIntervalDay({ttl_days})
-- SETTINGS
--     index_granularity = 8192,
--     storage_policy = 'policy_8tb_only',
--     min_age_to_force_merge_seconds = 172800,
--     min_age_to_force_merge_on_partition_only = 1;




-- old_db
-- CREATE DATABASE IF NOT EXISTS `{db_name}`;
--
-- CREATE TABLE IF NOT EXISTS `{db_name}`.`{table_name}`
-- (
--     `ts` DateTime DEFAULT 0,
--     `te` DateTime DEFAULT 0,
--     `sa` IPv4,
--     `da` IPv4,
--     `sp` UInt16 DEFAULT 0,
--     `dp` UInt16 DEFAULT 0,
--     `pr` UInt8,
--     `ipkt` UInt64,
--     `ibyt` UInt64,
--     `nsa` IPv4,
--     `in` UInt16 DEFAULT 0,
--     `out` UInt16 DEFAULT 0,
--     `exid` UInt16 DEFAULT 0,
--     `flowsrc` UInt16 DEFAULT 0
-- )
-- ENGINE = MergeTree
-- PARTITION BY toYYYYMMDD(ts)
-- PRIMARY KEY (ts, te, sa, da, dp)
-- ORDER BY (ts, te, sa, da, dp, sp)
-- TTL te + toIntervalDay({ttl_days})
-- SETTINGS index_granularity = 8192;
