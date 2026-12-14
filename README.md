# nfdump2clickhouse

Tooling to insert [nfcapd](https://github.com/phaag/nfdump) files into a ClickHouse database.

## Fork Information

This repository is a fork of the original `nfdump2clickhouse` project by **poorting**, available at:
[https://codeberg.org/poorting/nfdump2clickhouse](https://codeberg.org/poorting/nfdump2clickhouse)

The primary goal of this fork is to adapt the tool for higher throughput, lower memory/disk footprint, and specific operational needs.

### Key Modifications in this Fork

* Direct binary ingestion with `nfcapd2rowbin`:
  * Replaced the original `nfdump -o csv` -> temporary CSV/Parquet (Pyarrow/Polars) pipeline with a small Rust converter (`nfcapd2rowbin`) that reads `nfcapd` files directly and streams ClickHouse `RowBinary` over a pipe.
  * Eliminated intermediate CSV/Parquet files and temporary storage I/O completely, cutting end-to-end ingestion time by ~4x and worker memory usage from ~3.2 GB down to < 80 MB.
* Nfcapd file timestamp stability check:
  * Added `mtime` stability checks before processing new files to avoid reading incomplete files during slow network copies or rotations.
* External ClickHouse schema (`schema.sql`):
  * Moved `CREATE DATABASE` / `CREATE TABLE` DDL out of Python into `schema.sql` (configurable via `ch_schema_file` / `--schema-file`) so table codecs, engines, or storage policies can be adjusted without editing the code.
* ClickHouse retry and availability handling:
  * Added exponential backoff retries for transient ClickHouse errors (restarts, connection refused, `TOO_MANY_PARTS`, timeouts) with lightweight `SELECT 1` health checks between attempts.
* Live systemd status reporting (`--status`):
  * Added `sd_notify` integration (`STATUS=...`) to display active files, queue size, retries, and counters directly in `systemctl status` without flooding `journald`.
* Optimized ClickHouse table schema & configuration:
  * Tuned primary/order keys for filtering by `ts`, `te`, `sa`, `da`, `sp`, and `dp`.
  * Added the `nsa` (NAT translated source IP) column with a bloom filter index, modern column codecs (`DoubleDelta`, `T64`, `ZSTD`), daily partitioning (`toYYYYMMDD(ts)`), and a 365-day default TTL.
  * Removed fields not needed for this use case and switched `flowsrc`, `pr`, and IP columns to integer/IPv4 types to save disk space.
  * Added ASN database integration (script to convert CSV integer ranges to CIDR and load them into a ClickHouse IP Trie dictionary).
  * Included low-RAM ClickHouse server configuration examples.
* Deferred protocol resolution:
  * Protocol numbers (e.g. `6` -> `TCP`) are stored as `UInt8` during ingestion and resolved at query/display time in Grafana or the web UI.
* [Grafana integration](grafana/README.md):
  * Alerts for missing NetFlow time intervals and a dashboard covering database/partition sizes, minute-by-minute continuity, top ASNs, protocol breakdown, and basic anomaly panels (internal traffic, DNS flood, port scans, top IPs, small-packet ratio, top flows by speed).
* [Web interface](web/README.md):
  * Simple web UI for querying and viewing stored NetFlow records.
* NetFlow utilities:
  * Script for converting legacy NetFlow v5 files to v9 and a cron check script for detecting missing time intervals in ClickHouse.

---

## Introduction

The [nfdump](https://github.com/phaag/nfdump) / [nfsen](https://github.com/phaag/nfsen) combination is widely used to collect, analyze, and visualize network traffic. Once set up properly, it works well for day-to-day network and security operations.

One limitation, especially for security investigations, is that querying historical data over weeks or months with nfdump filters becomes slow—even with newer multi-threaded builds. This is not a flaw in nfdump itself; it just wasn't built for full-scan ad-hoc lookups across large archives. However, once you know the exact time window where an IP appeared, nfdump/nfsen can drill down into that slice very quickly.

Storing flow metadata in an analytical database like [ClickHouse](https://clickhouse.com/#getting_started) solves that lookup problem. ClickHouse is straightforward to run on a single beefy server or VM without setting up a complex distributed cluster.

## What it does

nfdump2clickhouse watches directories for newly rotated `nfcapd` files (`nfcapd.YYYYMMDDHHMM`), waits until the file stops changing, and streams its flow records directly into ClickHouse without aggregation or filtering.

The general flow (adapted from [Peter Haag's nfdump paper](https://www.first.org/resources/papers/conference2006/haag-peter-papers.pdf)) is:

* `nfcapd` receives NetFlow/IPFIX streams from exporters, buffers them, and rotates/renames the file every N minutes (typically 5 or 15 minutes) to `nfcapd.YYYYMMDDHHMM`.
* `nfdump2clickhouse` detects the new/renamed file via `inotify`, verifies that its `mtime` is stable, and pipes it through `nfcapd2rowbin` straight into `clickhouse-client` using `FORMAT RowBinary`.

![nfdump2parquet process](n2c-process.svg) *(Note: the diagram shows the legacy Parquet pipeline; current versions stream `RowBinary` directly without intermediate CSV or Parquet files.)*

Only the relevant fields are extracted and stored:

**Original upstream table:**

| name | description | data type |
|---|---|---|
| ts | Start time of the flow | DateTime |
| te | End time of the flow | DateTime |
| sa | Source IP address | String |
| da | Destination IP address | String |
| sp | Source port | UInt16 |
| dp | Destination port | UInt16 |
| pr | Protocol (e.g. 'TCP' or 'UDP') | String |
| flg | Flags (if pr is 'TCP') | String |
| ipkt | Number of packets in this flow | UInt64 |
| ibyt | Number of bytes in this flow | UInt64 |
| smk | Source mask | UInt8 |
| dmk | Destination mask | UInt8 |
| ra | IP address of the exporting router/device | String |
| in | Input interface number | UInt16 |
| out | Output interface number | UInt16 |
| sas | Source AS number | UInt16 |
| das | Destination AS number | UInt16 |
| exid | Exporter id | UInt16 |
| flowsrc | Label added by nfdump2clickhouse per exporter | String |

**Fork table:**

| name | description | data type |
|---|---|---|
| ts | Start time of the flow (or NAT event time) | DateTime |
| te | End time of the flow (or NAT event time) | DateTime |
| sa | Source IP address | IPv4 |
| da | Destination IP address | IPv4 |
| sp | Source port | UInt16 |
| dp | Destination port | UInt16 |
| pr | Protocol number | UInt8 |
| ipkt | Number of packets in this flow | UInt64 |
| ibyt | Number of bytes in this flow | UInt64 |
| nsa | NAT translated source IP address | IPv4 |
| in | Input interface number | UInt16 |
| out | Output interface number | UInt16 |
| exid | Exporter id | UInt16 |
| flowsrc | Numeric label (`0..65535`) set by config section name | UInt16 |

Because flows are read directly from `nfcapd` before any aggregation, each flow is one-sided: a connection between host X and server Y creates two separate records (one in each direction). This is why `opkt` and `obyt` are omitted.

### Storage requirements

With the current schema (`ZSTD(3)` / `T64+ZSTD(1)` / `DoubleDelta+LZ4` codecs and the `idx_nsa` bloom filter), ClickHouse achieves an average compression ratio of ~5.2x over the 49-byte raw row size (compared to ~25 GB per billion flows with the older schema). As a rule of thumb, 1 billion flows take roughly 8.7 GiB (~9.3 GB) of disk space, or around 115 million flows per GiB (~107 million flows per GB).

For example, if your network produces 2 billion (2000 million) flows per day on average and you want to store 90 days worth of flows, that works out to `(2000 / 115) * 90 ≈ 1565 GiB` (~1.53 TiB, or ~1.7 TB). Plan for around 2 TB to leave headroom for background partition merges.

![storage example](storage.png) *(Note: Storage example from grafana.)*


### Caveats

* Linux only (tested on Debian and Ubuntu).
* `nfdump2clickhouse` needs local filesystem access to the `nfcapd` files, though ClickHouse itself can run on a remote server (specified via `ch_host`).
* If you want to keep collection separate from your main NetFlow box, you can replicate incoming NetFlow streams using [samplicator](https://github.com/sleinen/samplicator) to a dedicated host running `nfcapd` with short local retention.

---

# Setting up

## Requirements

### nfdump / nfcapd

`nfcapd` (from the nfdump suite) is needed to collect flows and write `nfcapd.YYYYMMDDHHMM` files. Unlike earlier versions of this tool, `nfdump2clickhouse` no longer invokes the `nfdump` CLI to export CSV—reading is handled directly by `nfcapd2rowbin` (supports `nffile` layout v2 with `zstd`, `lz4`, or uncompressed blocks, and `nfxV3` records produced by nfdump 1.7.x).

### ClickHouse

#### Server
You can run ClickHouse via Docker (`docker compose up -d` if using the provided compose setup) or install it natively using the [official ClickHouse instructions](https://clickhouse.com/docs/en/install/#self-managed-install).

By default, `nfdump2clickhouse` assumes the `default` user with no password on `localhost`, or whichever credentials/host you configure in `nfdump2clickhouse.conf`. The user needs permissions to create databases/tables and insert data.

#### Client
`nfdump2clickhouse` uses `clickhouse-client` to create tables and ingest `RowBinary` streams.

Do not install `clickhouse-client` from old distribution repositories—use the official ClickHouse APT/RPM repository instead (e.g., `sudo apt-get install -y clickhouse-client`).

#### Creating the database and table
Databases and tables are created automatically on startup (or lazily when ClickHouse becomes available) using `schema.sql`. You can edit `schema.sql` or point `ch_schema_file` to a custom `.sql` file without modifying Python code.

---

## `nfcapd2rowbin` — Native ClickHouse `RowBinary` Converter

`nfcapd2rowbin` is a small Rust CLI utility that reads binary `nfcapd` files directly, decompresses blocks in parallel via `rayon`, and streams ClickHouse `RowBinary` rows (49 bytes per record) to `stdout`.

It replaces the old `nfdump -o csv` -> temporary CSV -> `Polars` -> temporary Parquet chain with a direct pipe:
`nfcapd2rowbin | clickhouse-client FORMAT RowBinary`

Why this was built:
* Avoids single-threaded text formatting in `nfdump` and parsing gigabytes of CSV back into binary in Python/Polars.
* Uses zero temporary storage (0 bytes written to disk, `tmpfs`, or `zram`), preventing leftover temp files from filling RAM after crashes or service restarts.
* Keeps worker memory usage under ~80 MB RSS instead of the ~3.2 GB previously retained by Polars/jemalloc.

Measured on ~15–19M flow files (stored on HDD):

| Stage | Before (nfdump + Polars) | After (nfcapd2rowbin) | Improvement |
|---|---|---|---|
| Data conversion / prep | 68 – 99s | < 7.3s (streamed) | > 10x faster (~90% less) |
| End-to-end CH ingestion | 84 – 119s | 14 – 26s | ~4x faster (~75% less) |
| Temp storage (tmpfs/zram) | Several GB per file | 0 bytes | Eliminated |
| Worker RSS memory | Up to ~3.2 GB | ~40–80 MB | ~40x lower |

### Building `nfcapd2rowbin`

You do not need to install Rust on the host. Build a static `musl` binary in one step using Docker BuildKit:

```bash
cd /opt/nfcapd2rowbin
DOCKER_BUILDKIT=1 docker build --network=host --output=. .
```

This leaves the compiled `./nfcapd2rowbin` binary in the current directory. You can verify its output against `nfdump` using `--csv --limit 10` or benchmark it with `--stats > /dev/null`.

### Exported fields and modifying them

`nfcapd2rowbin` exports a fixed 14-field layout (49 bytes per `RowBinary` row) and skips other V3 extensions (IPv6, VLAN, MAC, AS, MPLS, payload, etc.):

| # | Column | ClickHouse Type | Size | Source in `nfcapd` (`nfxV3`) |
|---|---|---|---|---|
| 1 | `ts` | `DateTime` (`UInt32`) | 4 B | `EXgenericFlow.msecFirst / 1000` (fallback: `msecEvent`) |
| 2 | `te` | `DateTime` (`UInt32`) | 4 B | `EXgenericFlow.msecLast / 1000` (fallback: `msecEvent` / `ts`) |
| 3 | `sa` | `IPv4` (`UInt32`) | 4 B | `EXipv4Flow.srcAddr` |
| 4 | `da` | `IPv4` (`UInt32`) | 4 B | `EXipv4Flow.dstAddr` |
| 5 | `sp` | `UInt16` | 2 B | `EXgenericFlow.srcPort` |
| 6 | `dp` | `UInt16` | 2 B | `EXgenericFlow.dstPort` |
| 7 | `pr` | `UInt8` | 1 B | `EXgenericFlow.proto` |
| 8 | `ipkt` | `UInt64` | 8 B | `EXgenericFlow.inPackets` |
| 9 | `ibyt` | `UInt64` | 8 B | `EXgenericFlow.inBytes` |
| 10 | `nsa` | `IPv4` (`UInt32`) | 4 B | `EXnatXlateIPv4.xlateSrcAddr` (`0.0.0.0` if absent) |
| 11 | `in` | `UInt16` | 2 B | `EXflowMisc.input` (`0` if absent) |
| 12 | `out` | `UInt16` | 2 B | `EXflowMisc.output` (`0` if absent) |
| 13 | `exid` | `UInt16` | 2 B | `recordHeaderV3.exporterID` |
| 14 | `flowsrc` | `UInt16` | 2 B | CLI `--flowsrc` flag (config section ID) |

Because `RowBinary` is a headerless raw byte stream, the field list is defined in code rather than a runtime config. To add, remove, or reorder fields, update these three places together:
1. `nfcapd2rowbin/src/main.rs`: extension ID constants (`EX_*_ID` from `nfxV3.h`), `FlowRow`, `ROW_BYTES`, `parse_v3_record()`, and `parse_payload()`, then rebuild the binary with Docker.
2. `nfdump2clickhouse.py`: column list in `insert_query` inside `_run_pipe_once()`.
3. `schema.sql`: matching column definitions in `CREATE TABLE`.

---

## nfdump2clickhouse Setup

### Python virtual environment
Create a Python virtual environment from the project directory (`watchdog` is the only Python dependency):

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

If `python3 -m venv` fails on Debian/Ubuntu, install `python3-venv` first (`sudo apt install python3-venv`).

### Testing

Run `./nfdump2clickhouse.py -h` to see all available options:

```text
usage: nfdump2clickhouse.py [-h] [-b basedir] [-d database.table] [--host host] [-u user] [-p password] [-j # of workers] [-f flowsrc]
                            [-c config file] [-l log file] [-i IMPORTS [IMPORTS ...]] [-n] [--converter-bin path] [--threads N]
                            [--schema-file path] [--ch-max-retries N] [--ch-retry-delay sec] [--ch-retry-max-delay sec]
                            [--debug] [--status] [-V]

options:
  -h, --help                show this help message and exit
  -b basedir                Base directory to watch for nfdump files
  -d database.table         ClickHouse <db>.<table> (default: test.testflows)
  --host host               ClickHouse hostname (default: localhost)
  -u user, --user user      ClickHouse username
  -p password, --password password
                            ClickHouse password
  -j # of workers           Number of concurrent files to process (default: 1)
  -f flowsrc                flowsrc integer id (default: 0)
  -c config file            Load config from this file
  -l log file               Log to file
  -i IMPORTS [...], --import IMPORTS [...]
                            nfcapd file(s) to convert and import
  --converter-bin path      Path to nfcapd2rowbin (default: /opt/nfcapd2rowbin/nfcapd2rowbin)
  --threads N               Threads per nfcapd2rowbin process (default: 4)
  --schema-file path        SQL file for DB/table creation (default: schema.sql)
  --ch-max-retries N        Max ClickHouse retries per file (0 = unlimited, default: 0)
  --ch-retry-delay sec      Initial retry delay in seconds (default: 5)
  --ch-retry-max-delay sec  Max retry delay in seconds (default: 60)
  --debug                   Show debug output
  --status                  Report live dynamic status to systemd (Status: line) or console
  -V, --version             Print version and exit
```

For quick CLI testing on a directory:
```bash
./nfdump2clickhouse.py -b /data/live/router1 -f 1
```
This creates `test.testflows` and processes new files as `nfcapd` rotates them. Press `Ctrl+C` to stop.

### Configuration

For normal operation, use a configuration file (see `nfdump2clickhouse.conf.example`):

```ini
[DEFAULT]
# Log to file instead of console/journald (leave commented when using systemd + --status)
#logfile=/var/log/nfdump2clickhouse.log

ch_table=nfdump.flows
ch_ttl=365
#ch_host=localhost
ch_user=default
#ch_password=your_password_here
#ch_schema_file=/opt/nfdump2clickhouse/schema.sql

converter_bin=/opt/nfcapd2rowbin/nfcapd2rowbin
converter_threads=4

# Retry indefinitely (0) on transient ClickHouse errors
ch_max_retries=0
ch_retry_initial_delay=5
ch_retry_max_delay=60

[1]
watchdir=/var/cache/nfdump
stability_delay_seconds=10
stability_max_checks=15
stability_check_interval_seconds=2.0
workers=1
```

Each watch section name must be an integer (`0..65535`) and is stored in the `flowsrc` column for all records coming from that directory. In the example above, flows from `/var/cache/nfdump` get `flowsrc = 1`.

By default, flows are stored in one shared table with a 365-day TTL (`te + toIntervalDay(ch_ttl)`), after which expired partitions/rows are removed automatically by ClickHouse. You can override `ch_table`, `ch_ttl`, `ch_user`, `ch_password`, or `ch_schema_file` per watch section if needed.

### Installing as a service

Run the install script with sudo:
```bash
sudo ./install.sh
```

If using `--status` for live progress updates in `systemctl status`, make sure the systemd unit uses `Type=notify`:
```ini
[Service]
Type=notify
ExecStart=/opt/nfdump2clickhouse/venv/bin/python /opt/nfdump2clickhouse/nfdump2clickhouse.py -c /usr/local/etc/nfdump2clickhouse.conf --status
```

Check status and logs:
```bash
systemctl status nfdump2clickhouse
journalctl -f -u nfdump2clickhouse --output=cat
```

---

## Example queries

See the [ClickHouse SQL reference](https://clickhouse.com/docs/en/sql-reference) for full syntax details. Below are some common queries (assuming `use nfdump;`):

Find all flows starting after `2024-01-01` with destination IP `1.2.3.4` and destination port `100`:
```sql
SELECT * FROM flows WHERE ts > '2024-01-01' AND da = '1.2.3.4' AND dp = 100;
```

Find flows from subnet `4.3.2.0/24` to `1.2.3.4:100`:
```sql
SELECT * FROM flows WHERE ts > '2024-01-01' AND isIPAddressInRange(sa, '4.3.2.0/24') AND da = '1.2.3.4' AND dp = 100;
```

Find flows to either `1.2.3.4` or `10.11.12.13` on port `100`:
```sql
SELECT * FROM flows WHERE ts > '2024-01-01' AND da IN ('1.2.3.4', '10.11.12.13') AND dp = 100;
```

Delete selected rows from a partition:
```sql
DELETE FROM nfdump.flows IN PARTITION '20241119' WHERE ts <= toDateTime('2024-11-19 23:30:00');
```

Deduplicate a partition (for example, after re-importing overlapping data):
```sql
OPTIMIZE TABLE nfdump.flows PARTITION '20241119' DEDUPLICATE;
```

---

## Utils instructions

Check whether all data for a day has been written to ClickHouse (warns on missing intervals):
```bash
./check_days.sh                     # Check today and yesterday
./check_days.sh 2025-04-15          # Check a specific day
./check_days.sh [date] [output_dir] # Output to file
```

Convert all legacy NetFlow v5 files in a folder to NetFlow v9 format:
```bash
./convert_v5-v9.sh path_to_v5_dir path_to_v9_dir # The same path can be used
```
