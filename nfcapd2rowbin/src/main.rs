use rayon::prelude::*;
use std::cell::RefCell;
use std::env;
use std::fmt::Write as FmtWrite;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::net::Ipv4Addr;
use std::process;
use std::time::Instant;

const MAGIC: u16 = 0xA50C;
const LAYOUT_VERSION_2: u16 = 2;

const NOT_COMPRESSED: u8 = 0;
const LZO_COMPRESSED: u8 = 1;
const BZ2_COMPRESSED: u8 = 2;
const LZ4_COMPRESSED: u8 = 3;
const ZSTD_COMPRESSED: u8 = 4;

const DATA_BLOCK_TYPE_3: u16 = 3;
const FLAG_BLOCK_UNCOMPRESSED: u16 = 0x1;

const V3_RECORD: u16 = 11;

const EX_GENERIC_FLOW_ID: u16 = 1;
const EX_IPV4_FLOW_ID: u16 = 2;
const EX_FLOW_MISC_ID: u16 = 4;
const EX_NSEL_COMMON_ID: u16 = 19;
const EX_NAT_XLATE_IPV4_ID: u16 = 20;
const EX_NAT_COMMON_ID: u16 = 25;

const MAX_BLOCK_BUFF_SIZE: usize = 5 * 1024 * 1024;
const BATCH_BLOCKS: usize = 32;
const ROW_BYTES: usize = 49;

thread_local! {
    static DECOMP_BUF: RefCell<Vec<u8>> = RefCell::new(vec![0u8; MAX_BLOCK_BUFF_SIZE]);
}

struct Config {
    input_path: String,
    flowsrc: u16,
    threads: usize,
    csv_mode: bool,
    limit: Option<usize>,
    stats: bool,
}

struct RawBlock {
    num_records: u32,
    block_type: u16,
    uncompressed: bool,
    payload: Vec<u8>,
}

#[derive(Clone, Copy)]
struct FlowRow {
    ts_ms: u64,
    te_ms: u64,
    sa: u32,
    da: u32,
    sp: u16,
    dp: u16,
    pr: u8,
    ipkt: u64,
    ibyt: u64,
    nsa: u32,
    in_if: u16,
    out_if: u16,
    exid: u16,
}

#[inline]
fn read_u16(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}

#[inline]
fn read_u32(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline]
fn read_u64(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        b[off], b[off + 1], b[off + 2], b[off + 3],
        b[off + 4], b[off + 5], b[off + 6], b[off + 7],
    ])
}

fn format_utc_ms(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let millis = (ms % 1000) as u32;
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3600;
    let min = (sec_of_day % 3600) / 60;
    let sec = sec_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };

    format!("{y:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{millis:03}")
}

#[inline]
fn parse_v3_record(rec: &[u8]) -> Option<FlowRow> {
    if rec.len() < 12 {
        return None;
    }
    let num_elements = read_u16(rec, 4) as usize;
    let exporter_id = read_u16(rec, 8);

    let mut msec_first: u64 = 0;
    let mut msec_last: u64 = 0;
    let mut msec_event: u64 = 0;
    let mut sa: u32 = 0;
    let mut da: u32 = 0;
    let mut sp: u16 = 0;
    let mut dp: u16 = 0;
    let mut pr: u8 = 0;
    let mut ipkt: u64 = 0;
    let mut ibyt: u64 = 0;
    let mut nsa: u32 = 0;
    let mut in_if: u16 = 0;
    let mut out_if: u16 = 0;

    let mut pos = 12usize;
    for _ in 0..num_elements {
        if pos + 4 > rec.len() {
            break;
        }
        let el_type = read_u16(rec, pos);
        let el_len = read_u16(rec, pos + 2) as usize;
        if el_len < 4 || pos + el_len > rec.len() {
            break;
        }
        let body = &rec[pos + 4..pos + el_len];

        match el_type {
            EX_GENERIC_FLOW_ID if body.len() >= 48 => {
                msec_first = read_u64(body, 0);
                msec_last = read_u64(body, 8);
                ipkt = read_u64(body, 24);
                ibyt = read_u64(body, 32);
                sp = read_u16(body, 40);
                dp = read_u16(body, 42);
                pr = body[44];
            }
            EX_IPV4_FLOW_ID if body.len() >= 8 => {
                sa = read_u32(body, 0);
                da = read_u32(body, 4);
            }
            EX_FLOW_MISC_ID if body.len() >= 8 => {
                in_if = read_u32(body, 0) as u16;
                out_if = read_u32(body, 4) as u16;
            }
            EX_NAT_XLATE_IPV4_ID if body.len() >= 4 => {
                nsa = read_u32(body, 0);
            }
            EX_NAT_COMMON_ID | EX_NSEL_COMMON_ID if body.len() >= 8 => {
                msec_event = read_u64(body, 0);
            }
            _ => {}
        }

        pos += el_len;
    }

    let ts_ms = if msec_first != 0 { msec_first } else { msec_event };
    let te_ms = if msec_last != 0 {
        msec_last
    } else if msec_event != 0 {
        msec_event
    } else {
        ts_ms
    };

    Some(FlowRow {
        ts_ms,
        te_ms,
        sa,
        da,
        sp,
        dp,
        pr,
        ipkt,
        ibyt,
        nsa,
        in_if,
        out_if,
        exid: exporter_id,
    })
}

fn parse_payload(
    payload: &[u8],
    num_records: u32,
    flowsrc: u16,
    csv_mode: bool,
) -> Result<(Vec<u8>, usize), String> {
    let cap = if csv_mode {
        num_records as usize * 96
    } else {
        num_records as usize * ROW_BYTES
    };
    let mut out = Vec::with_capacity(cap);
    let mut line = if csv_mode {
        String::with_capacity(128)
    } else {
        String::new()
    };
    let mut count = 0usize;
    let mut pos = 0usize;

    for _ in 0..num_records {
        if pos + 4 > payload.len() {
            break;
        }
        let rec_type = read_u16(payload, pos);
        let rec_size = read_u16(payload, pos + 2) as usize;
        if rec_size < 4 || pos + rec_size > payload.len() {
            return Err(format!(
                "Corrupt record header: type={rec_type}, size={rec_size}, pos={pos}, len={}",
                payload.len()
            ));
        }

        if rec_type == V3_RECORD {
            if let Some(row) = parse_v3_record(&payload[pos..pos + rec_size]) {
                if csv_mode {
                    line.clear();
                    let _ = writeln!(
                        line,
                        "{},{},{},{},{},{},{},{},{},{},{},{},{}",
                        format_utc_ms(row.ts_ms),
                        format_utc_ms(row.te_ms),
                        Ipv4Addr::from(row.sa),
                        Ipv4Addr::from(row.da),
                        row.sp,
                        row.dp,
                        row.pr,
                        row.ipkt,
                        row.ibyt,
                        Ipv4Addr::from(row.nsa),
                        row.in_if,
                        row.out_if,
                        row.exid
                    );
                    out.extend_from_slice(line.as_bytes());
                } else {
                    let ts_sec = (row.ts_ms / 1000) as u32;
                    let te_sec = (row.te_ms / 1000) as u32;
                    out.extend_from_slice(&ts_sec.to_le_bytes());
                    out.extend_from_slice(&te_sec.to_le_bytes());
                    out.extend_from_slice(&row.sa.to_le_bytes());
                    out.extend_from_slice(&row.da.to_le_bytes());
                    out.extend_from_slice(&row.sp.to_le_bytes());
                    out.extend_from_slice(&row.dp.to_le_bytes());
                    out.push(row.pr);
                    out.extend_from_slice(&row.ipkt.to_le_bytes());
                    out.extend_from_slice(&row.ibyt.to_le_bytes());
                    out.extend_from_slice(&row.nsa.to_le_bytes());
                    out.extend_from_slice(&row.in_if.to_le_bytes());
                    out.extend_from_slice(&row.out_if.to_le_bytes());
                    out.extend_from_slice(&row.exid.to_le_bytes());
                    out.extend_from_slice(&flowsrc.to_le_bytes());
                }
                count += 1;
            }
        }

        pos += rec_size;
    }

    Ok((out, count))
}

fn process_block(
    block: &RawBlock,
    file_compression: u8,
    flowsrc: u16,
    csv_mode: bool,
) -> Result<(Vec<u8>, usize), String> {
    if block.block_type != DATA_BLOCK_TYPE_3 {
        return Ok((Vec::new(), 0));
    }

    let effective_comp = if block.uncompressed {
        NOT_COMPRESSED
    } else {
        file_compression
    };

    match effective_comp {
        NOT_COMPRESSED => parse_payload(&block.payload, block.num_records, flowsrc, csv_mode),
        ZSTD_COMPRESSED => DECOMP_BUF.with(|cell| {
            let mut decomp_buf = cell.borrow_mut();
            let n = zstd::bulk::decompress_to_buffer(&block.payload, &mut decomp_buf)
                .map_err(|e| format!("ZSTD decompress error: {e}"))?;
            parse_payload(&decomp_buf[..n], block.num_records, flowsrc, csv_mode)
        }),
        LZ4_COMPRESSED => DECOMP_BUF.with(|cell| {
            let mut decomp_buf = cell.borrow_mut();
            let n = lz4_flex::block::decompress_into(&block.payload, &mut decomp_buf)
                .map_err(|e| format!("LZ4 decompress error: {e}"))?;
            parse_payload(&decomp_buf[..n], block.num_records, flowsrc, csv_mode)
        }),
        other => Err(format!(
            "Unsupported compression ID {other} (supported: none=0, lz4=3, zstd=4)"
        )),
    }
}

fn parse_args() -> Config {
    let args: Vec<String> = env::args().collect();
    let mut input_path: Option<String> = None;
    let mut flowsrc: u16 = 0;
    let mut threads: usize = 4;
    let mut csv_mode = false;
    let mut limit: Option<usize> = None;
    let mut stats = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "-r" | "--input" => {
                i += 1;
                input_path = args.get(i).cloned();
            }
            "-f" | "--flowsrc" => {
                i += 1;
                let v = args.get(i).unwrap_or_else(|| {
                    eprintln!("Missing value for --flowsrc");
                    process::exit(2);
                });
                flowsrc = v.parse().unwrap_or_else(|_| {
                    eprintln!("Invalid --flowsrc (expected u16 0..65535): {v}");
                    process::exit(2);
                });
            }
            "-t" | "--threads" => {
                i += 1;
                let v = args.get(i).unwrap_or_else(|| {
                    eprintln!("Missing value for --threads");
                    process::exit(2);
                });
                threads = v.parse().unwrap_or(4).max(1);
            }
            "--csv" => csv_mode = true,
            "--stats" => stats = true,
            "-c" | "--limit" => {
                i += 1;
                let v = args.get(i).unwrap_or_else(|| {
                    eprintln!("Missing value for --limit");
                    process::exit(2);
                });
                limit = Some(v.parse().unwrap_or_else(|_| {
                    eprintln!("Invalid --limit: {v}");
                    process::exit(2);
                }));
            }
            "-h" | "--help" => {
                eprintln!(
                    "Usage: {} -r <nfcapd_file> [--flowsrc <u16>] [--threads <N>] [--csv] [--limit <N>] [--stats]",
                    args[0]
                );
                process::exit(0);
            }
            other if !other.starts_with('-') && input_path.is_none() => {
                input_path = Some(other.to_string());
            }
            other => {
                eprintln!("Unknown argument: {other}");
                process::exit(2);
            }
        }
        i += 1;
    }

    let input_path = input_path.unwrap_or_else(|| {
        eprintln!("Usage: {} -r <nfcapd_file> [--flowsrc <u16>] [--threads <N>] [--csv] [--limit <N>] [--stats]", args[0]);
        process::exit(2);
    });

    Config {
        input_path,
        flowsrc,
        threads,
        csv_mode,
        limit,
        stats,
    }
}

fn main() {
    let cfg = parse_args();
    let t_start = Instant::now();

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(cfg.threads)
        .build()
        .expect("Failed to build rayon thread pool");

    let file = File::open(&cfg.input_path).unwrap_or_else(|e| {
        eprintln!("Failed to open '{}': {e}", cfg.input_path);
        process::exit(1);
    });
    let mut reader = BufReader::with_capacity(1024 * 1024, file);

    let mut hdr = [0u8; 40];
    if let Err(e) = reader.read_exact(&mut hdr) {
        eprintln!("Failed to read nffile header: {e}");
        process::exit(1);
    }

    let magic = read_u16(&hdr, 0);
    let version = read_u16(&hdr, 2);
    let compression = hdr[16];
    let encryption = hdr[17];
    let num_blocks = read_u32(&hdr, 36);

    if magic != MAGIC {
        eprintln!("Bad magic: 0x{magic:04X} (expected 0x{MAGIC:04X})");
        process::exit(1);
    }
    if version != LAYOUT_VERSION_2 {
        eprintln!("Unsupported nffile layout version: {version} (expected {LAYOUT_VERSION_2})");
        process::exit(1);
    }
    if encryption != 0 {
        eprintln!("Encrypted nffile is not supported");
        process::exit(1);
    }
    if compression == LZO_COMPRESSED || compression == BZ2_COMPRESSED {
        eprintln!("Compression {compression} (LZO/BZ2) not enabled in this build");
        process::exit(1);
    }

    let stdout = io::stdout();
    let mut writer = BufWriter::with_capacity(1024 * 1024, stdout.lock());

    if cfg.csv_mode {
        if let Err(e) = writeln!(
            writer,
            "firstSeen,lastSeen,srcAddr,dstAddr,srcPort,dstPort,proto,inPackets,inBytes,srcXIP,input,output,exporterID"
        ) {
            if e.kind() == ErrorKind::BrokenPipe {
                return;
            }
            eprintln!("Write error: {e}");
            process::exit(1);
        }
    }

    let max_batch = if cfg.limit.is_some() { 1 } else { BATCH_BLOCKS };
    let mut blocks_read: u32 = 0;
    let mut total_rows: usize = 0;
    let mut total_bytes_out: usize = 0;
    let mut broken_pipe = false;

    while blocks_read < num_blocks && !broken_pipe {
        if let Some(lim) = cfg.limit {
            if total_rows >= lim {
                break;
            }
        }

        let mut batch = Vec::with_capacity(max_batch);
        while batch.len() < max_batch && blocks_read < num_blocks {
            let mut bh = [0u8; 12];
            match reader.read_exact(&mut bh) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                Err(e) => {
                    eprintln!("Error reading block header: {e}");
                    process::exit(1);
                }
            }

            let b_num_records = read_u32(&bh, 0);
            let b_size = read_u32(&bh, 4) as usize;
            let b_type = read_u16(&bh, 8);
            let b_flags = read_u16(&bh, 10);

            if b_size > MAX_BLOCK_BUFF_SIZE {
                eprintln!("Invalid block size: {b_size}");
                process::exit(1);
            }

            let mut payload = vec![0u8; b_size];
            if let Err(e) = reader.read_exact(&mut payload) {
                eprintln!("Error reading block payload ({b_size} bytes): {e}");
                process::exit(1);
            }

            batch.push(RawBlock {
                num_records: b_num_records,
                block_type: b_type,
                uncompressed: (b_flags & FLAG_BLOCK_UNCOMPRESSED) != 0,
                payload,
            });
            blocks_read += 1;
        }

        if batch.is_empty() {
            break;
        }

        let results: Vec<Result<(Vec<u8>, usize), String>> = if batch.len() == 1 {
            vec![process_block(&batch[0], compression, cfg.flowsrc, cfg.csv_mode)]
        } else {
            pool.install(|| {
                batch
                    .par_iter()
                    .map(|blk| process_block(blk, compression, cfg.flowsrc, cfg.csv_mode))
                    .collect()
            })
        };

        for res in results {
            let (buf, cnt) = match res {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("Block processing error: {err}");
                    process::exit(1);
                }
            };

            if cnt == 0 {
                continue;
            }

            if let Some(lim) = cfg.limit {
                let remaining = lim.saturating_sub(total_rows);
                if remaining == 0 {
                    break;
                }
                if cnt > remaining {
                    let slice = if cfg.csv_mode {
                        let s = std::str::from_utf8(&buf).unwrap();
                        let mut end = 0;
                        let mut lines = 0;
                        for (idx, ch) in s.char_indices() {
                            if ch == '\n' {
                                lines += 1;
                                if lines == remaining {
                                    end = idx + 1;
                                    break;
                                }
                            }
                        }
                        &buf[..end]
                    } else {
                        &buf[..remaining * ROW_BYTES]
                    };

                    if let Err(e) = writer.write_all(slice) {
                        if e.kind() == ErrorKind::BrokenPipe {
                            broken_pipe = true;
                            break;
                        }
                        eprintln!("Write error: {e}");
                        process::exit(1);
                    }
                    total_rows += remaining;
                    total_bytes_out += slice.len();
                    break;
                }
            }

            if let Err(e) = writer.write_all(&buf) {
                if e.kind() == ErrorKind::BrokenPipe {
                    broken_pipe = true;
                    break;
                }
                eprintln!("Write error: {e}");
                process::exit(1);
            }
            total_rows += cnt;
            total_bytes_out += buf.len();
        }
    }

    if !broken_pipe {
        if let Err(e) = writer.flush() {
            if e.kind() != ErrorKind::BrokenPipe {
                eprintln!("Flush error: {e}");
                process::exit(1);
            }
        }
    }

    if cfg.stats {
        let elapsed = t_start.elapsed().as_secs_f64();
        eprintln!(
            "Processed {} blocks, {} flow records, {:.2} MB output in {:.3}s ({:.2}M rows/s)",
            blocks_read,
            total_rows,
            total_bytes_out as f64 / (1024.0 * 1024.0),
            elapsed,
            (total_rows as f64 / 1_000_000.0) / elapsed.max(0.001)
        );
    }
}
