#! /usr/bin/env python3
import os
import sys
import time
import pprint
import logging
from logging import handlers
import argparse
import configparser
import textwrap
import signal
import shutil
import subprocess
import threading
import socket
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from watchdog.observers import Observer
from watchdog.events import RegexMatchingEventHandler

program_name = os.path.basename(__file__)
VERSION = "0.3.5-rowbin"
DEFAULT_CONVERTER_BIN = "/opt/nfcapd2rowbin/nfcapd2rowbin"
DEFAULT_CONVERTER_THREADS = 4
DEFAULT_SCHEMA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")

DEFAULT_SCHEMA_FALLBACK = """\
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
"""

NON_RETRYABLE_CH_CODES = {
    16,   # NO_SUCH_COLUMN_IN_TABLE
    27,   # CANNOT_PARSE_INPUT_ASSERTION_FAILED
    33,   # CANNOT_READ_ALL_DATA
    47,   # UNKNOWN_IDENTIFIER
    53,   # TYPE_MISMATCH
    60,   # UNKNOWN_TABLE
    62,   # SYNTAX_ERROR
    81,   # UNKNOWN_DATABASE
    108,  # NO_DATA_TO_INSERT
    516,  # AUTHENTICATION_FAILED
}

logger = logging.getLogger(program_name)
sig_received = False
_table_init_lock = threading.Lock()


###############################################################################
def _interruptible_sleep(seconds: float) -> bool:
    end = time.time() + max(0.0, seconds)
    while not sig_received:
        remaining = end - time.time()
        if remaining <= 0:
            return False
        time.sleep(min(0.5, remaining))
    return True


def extract_clickhouse_error_code(returncode: int, stderr_text: str) -> int:
    if stderr_text:
        match = re.search(r'Code:\s*(\d+)', stderr_text)
        if match:
            return int(match.group(1))
    return returncode


def sd_notify(message: str) -> bool:
    sock_path = os.environ.get("NOTIFY_SOCKET")
    if not sock_path:
        return False
    try:
        if sock_path.startswith("@"):
            sock_path = "\0" + sock_path[1:]
        elif sock_path.startswith("vsock:"):
            return False
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.connect(sock_path)
            sock.sendall(message.encode("utf-8"))
        return True
    except Exception:
        return False


class StatusTracker:
    def __init__(self, workers=1, enabled=False, watch_count=0):
        self.workers = max(1, int(workers))
        self.enabled = enabled
        self.watch_count = watch_count
        self.has_systemd_socket = bool(os.environ.get("NOTIFY_SOCKET"))

        self._lock = threading.Lock()
        self.checking = {}
        self.queued = {}
        self.active = {}
        self.waiting = {}
        self.extra_queued = 0
        self.done_ok = 0
        self.done_empty = 0
        self.done_skipped = 0
        self.done_err = 0
        self.last_result = ""
        self._last_sent_text = ""
        self._last_notify_ts = 0.0
        self._last_console_ts = 0.0

    def set_extra_queue(self, count: int):
        with self._lock:
            self.extra_queued = max(0, int(count))
        self.update()

    def on_stability_start(self, filepath: str):
        with self._lock:
            self.checking[filepath] = time.time()
        self.update()

    def on_stability_cancel(self, filepath: str):
        with self._lock:
            self.checking.pop(filepath, None)
            self.queued.pop(filepath, None)
        self.update()

    def on_queued(self, filepath: str):
        with self._lock:
            self.checking.pop(filepath, None)
            self.queued[filepath] = time.time()
        self.update()

    def on_started(self, filepath: str):
        with self._lock:
            self.checking.pop(filepath, None)
            self.queued.pop(filepath, None)
            self.waiting.pop(filepath, None)
            self.active[filepath] = time.time()
        self.update()

    def on_waiting_ch(self, filepath: str, attempt: int, next_retry_ts: float, reason: str):
        with self._lock:
            self.active.pop(filepath, None)
            self.waiting[filepath] = (attempt, next_retry_ts, reason)
        self.update(force=True)

    def on_completed(self, filepath: str, duration: float = None, ok: bool = True, empty: bool = False, missing: bool = False):
        name = os.path.basename(filepath) if filepath else "?"
        with self._lock:
            self.queued.pop(filepath, None)
            self.waiting.pop(filepath, None)
            self.active.pop(filepath, None)
            if missing:
                self.done_skipped += 1
                self.last_result = f"{name} (deleted/skipped)"
            elif ok and empty:
                self.done_empty += 1
                self.last_result = f"{name} (empty)"
            elif ok:
                self.done_ok += 1
                self.last_result = f"{name} ({duration:.1f}s)" if duration is not None else name
            else:
                self.done_err += 1
                self.last_result = f"{name} (FAILED)"
        self.update()

    def has_active_work(self) -> bool:
        with self._lock:
            return bool(self.active or self.waiting or self.queued or self.checking or self.extra_queued)

    def _build_status_text_locked(self) -> str:
        now = time.time()
        extra_stats = []
        if self.done_empty > 0:
            extra_stats.append(f"empty: {self.done_empty}")
        if self.done_skipped > 0:
            extra_stats.append(f"skipped: {self.done_skipped}")
        extra_stats.append(f"err: {self.done_err}")
        stats = f"Done: {self.done_ok} ({', '.join(extra_stats)})"

        total_queued = len(self.queued) + self.extra_queued
        parts = []

        if self.active:
            running_desc = [
                f"{os.path.basename(path)} ({int(now - ts)}s)"
                for path, ts in list(self.active.items())
            ]
            parts.append(f"Processing: {', '.join(running_desc)}")

        if self.waiting:
            wait_desc = []
            for path, (attempt, next_ts, reason) in list(self.waiting.items()):
                rem = max(0, int(next_ts - now))
                wait_desc.append(f"{os.path.basename(path)} (try #{attempt}, in {rem}s, {reason})")
            parts.append(f"Waiting CH: {', '.join(wait_desc)}")

        if total_queued > 0:
            parts.append(f"Queue: {total_queued}")

        if self.checking:
            if not parts:
                names = [os.path.basename(p) for p in list(self.checking.keys())[:2]]
                suffix = f" (+{len(self.checking) - 2})" if len(self.checking) > 2 else ""
                parts.append(f"Stability check ({len(self.checking)}): {', '.join(names)}{suffix}")
            else:
                parts.append(f"Stability check: {len(self.checking)}")

        if parts:
            parts.append(stats)
            return " | ".join(parts)

        if self.last_result:
            return f"Idle | {stats} | Last: {self.last_result}"
        if self.watch_count > 0:
            return f"Idle | Watching {self.watch_count} dir(s) | {stats}"
        return f"Idle | {stats}"

    def update(self, force: bool = False):
        if not self.enabled:
            return
        with self._lock:
            text = self._build_status_text_locked()
            now = time.time()
            changed = (text != self._last_sent_text)

            if self.has_systemd_socket:
                if not force and not changed and (now - self._last_notify_ts < 1.0):
                    return
                self._last_sent_text = text
                self._last_notify_ts = now
            else:
                if not force and not changed and (now - self._last_console_ts < 15.0):
                    return
                self._last_sent_text = text
                self._last_console_ts = now

        if self.has_systemd_socket:
            sd_notify(f"STATUS={text}")
        else:
            logger.info(f"[STATUS] {text}")


###############################################################################
class Handler(RegexMatchingEventHandler):

    def __init__(self, executor, config, status_tracker=None):
        super().__init__(regexes=[r'.*/nfcapd\.\d{12}$'], ignore_directories=True)
        self.config = config
        self.executor = executor
        self.status_tracker = status_tracker

        self.stability_delay = int(config.get('stability_delay_seconds', 5))
        self.stability_checks = int(config.get('stability_max_checks', 10))
        self.check_interval = float(config.get('stability_check_interval_seconds', 1.0))

        self.processing_files = set()
        self._pending_futures = {}
        self._lock = threading.Lock()
        self._stability_executor = ThreadPoolExecutor(max_workers=16, thread_name_prefix="stability")
        self._stopped = False

    def stop(self):
        self._stopped = True
        self._stability_executor.shutdown(wait=False, cancel_futures=True)

    def _remove_from_processing(self, filepath, context=""):
        with self._lock:
            self._pending_futures.pop(filepath, None)
            if filepath in self.processing_files:
                self.processing_files.remove(filepath)
                logger.debug(f"Removed {filepath} from processing_files set ({context}).")

    def _cancel_if_pending(self, path, reason="deleted"):
        fut_to_cancel = None
        was_checking = False
        with self._lock:
            if path in self.processing_files:
                fut_to_cancel = self._pending_futures.get(path)
                if fut_to_cancel is None:
                    self.processing_files.discard(path)
                    was_checking = True

        if fut_to_cancel is not None:
            if fut_to_cancel.cancel():
                logger.info(f"Cancelled queued task ({reason}): {path}")
        elif was_checking:
            logger.info(f"Cancelled stability check ({reason}): {path}")
            if self.status_tracker:
                self.status_tracker.on_stability_cancel(path)

    def completed_callback(self, result, original_source_file):
        total_duration = None
        is_empty = False
        is_missing = False
        if result:
            total_duration = result.get('total_duration', 0.0)
            is_empty = bool(result.get('empty', False))
            is_missing = bool(result.get('missing', False))
            stats_line = result.get('stats', '')
            if is_missing:
                pass
            elif is_empty:
                logger.info(f"Skipped empty: {result['src']} (0 flow records) in {total_duration:.2f}s")
            else:
                logger.info(f"Completed: {result['src']} in {total_duration:.2f}s")
                if stats_line:
                    logger.info(f"\t {stats_line}")
        else:
            if sig_received:
                logger.info(f"Processing stopped due to shutdown signal for {original_source_file}.")
            else:
                logger.warning(f"Processing failed for {original_source_file}.")

        self._remove_from_processing(original_source_file, "after completion")
        if self.status_tracker:
            self.status_tracker.on_completed(
                original_source_file,
                duration=total_duration,
                ok=bool(result),
                empty=is_empty,
                missing=is_missing,
            )

    def error_callback(self, error, original_source_file):
        logger.error(f"Error from worker for {original_source_file}: {error}", exc_info=True)
        self._remove_from_processing(original_source_file, "after error")
        if self.status_tracker:
            self.status_tracker.on_completed(original_source_file, ok=False)

    def _on_future_done(self, fut, source_file):
        if fut.cancelled():
            self._remove_from_processing(source_file, "cancelled")
            if self.status_tracker:
                self.status_tracker.on_completed(source_file, duration=0.0, ok=True, missing=True)
            return
        try:
            res = fut.result()
            self.completed_callback(res, source_file)
        except Exception as err:
            self.error_callback(err, source_file)

    def _check_stability_and_submit(self, source_file):
        logger.debug(f"Checking stability for {source_file}...")
        last_mtime = -1
        stable_since = -1
        checks_done = 0
        submitted_to_pool = False

        try:
            while checks_done < self.stability_checks and not self._stopped and not sig_received:
                with self._lock:
                    if source_file not in self.processing_files:
                        return
                checks_done += 1
                try:
                    if not os.path.exists(source_file):
                        logger.warning(f"File {source_file} disappeared during stability check. Skipping.")
                        return

                    current_mtime = os.path.getmtime(source_file)
                    now = time.time()

                    if last_mtime == -1:
                        last_mtime = current_mtime
                        stable_since = now
                        logger.debug(f"[{checks_done}/{self.stability_checks}] Initial mtime for {os.path.basename(source_file)}: {last_mtime}")
                    elif current_mtime != last_mtime:
                        logger.debug(f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} modified again. Resetting timer.")
                        last_mtime = current_mtime
                        stable_since = now
                    else:
                        stable_duration = now - stable_since
                        logger.debug(f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} stable for {stable_duration:.2f}s.")
                        if stable_duration >= self.stability_delay:
                            if self._stopped or sig_received:
                                return

                            with self._lock:
                                if source_file not in self.processing_files:
                                    return

                            logger.info(
                                f"File {os.path.basename(source_file)} is stable for "
                                f"{stable_duration:.2f}s (>= {self.stability_delay}s). Submitting."
                            )
                            if self.status_tracker:
                                self.status_tracker.on_queued(source_file)

                            with self._lock:
                                if self._stopped or sig_received or source_file not in self.processing_files:
                                    if self.status_tracker:
                                        self.status_tracker.on_stability_cancel(source_file)
                                    return
                                fut = self.executor.submit(convert, source_file, self.config, self.status_tracker)
                                self._pending_futures[source_file] = fut
                                submitted_to_pool = True

                            fut.add_done_callback(lambda f, sf=source_file: self._on_future_done(f, sf))
                            return

                except FileNotFoundError:
                    logger.warning(f"File {source_file} not found during stability check. Skipping.")
                    return
                except Exception as e:
                    logger.error(f"Error checking stability for {source_file}: {e}", exc_info=True)

                if checks_done < self.stability_checks and not self._stopped and not sig_received:
                    time.sleep(self.check_interval)

            if not self._stopped and not sig_received:
                logger.warning(
                    f"File {os.path.basename(source_file)} did not stabilize within "
                    f"{self.stability_checks} checks ({self.stability_checks * self.check_interval:.1f}s max wait). Skipping."
                )
        finally:
            if not submitted_to_pool:
                self._remove_from_processing(source_file, "pre-submission exit")
                if self.status_tracker:
                    self.status_tracker.on_stability_cancel(source_file)

    def _schedule_stability_check(self, path, event_type):
        if self._stopped or sig_received:
            return
        if not (self.regexes and re.match(self.regexes[0], path)):
            logger.debug(f"Ignoring {event_type} event for non-matching file name: {path}")
            return

        with self._lock:
            if path in self.processing_files:
                logger.debug(f"File {path} is already being processed or checked ({event_type} event). Ignoring.")
                return
            self.processing_files.add(path)

        logger.debug(f"Added {path} to processing_files set ({event_type} event). Scheduling stability check.")
        if self.status_tracker:
            self.status_tracker.on_stability_start(path)

        try:
            self._stability_executor.submit(self._check_stability_and_submit, path)
        except Exception as e:
            logger.error(f"Failed to schedule stability check for {path}: {e}")
            self._remove_from_processing(path, "executor submit failure")
            if self.status_tracker:
                self.status_tracker.on_stability_cancel(path)

    def on_moved(self, event):
        logger.debug(f'Received moved event - {event.src_path} -> {event.dest_path}')
        if event.src_path != event.dest_path:
            self._cancel_if_pending(event.src_path, reason="moved")
        self._schedule_stability_check(event.dest_path, "move")

    def on_created(self, event):
        logger.debug(f'Received created event - {event.src_path}')
        self._schedule_stability_check(event.src_path, "create")

    def on_deleted(self, event):
        logger.debug(f'Received deleted event - {event.src_path}')
        self._cancel_if_pending(event.src_path, reason="deleted")

    def dispatch(self, event):
        try:
            super().dispatch(event)
        except TypeError as te:
            logger.error(f'TypeError on dispatch event: {te} | Event: {event}')
        except Exception as e:
            logger.error(f'Unexpected error during event dispatch: {e}', exc_info=True)


###############################################################################
class ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        print('\n\033[1;33mError: {}\x1b[0m\n'.format(message))
        self.print_help(sys.stderr)
        self.exit(2)


class CustomConsoleFormatter(logging.Formatter):
    def format(self, record):
        info = ''
        warning = '\033[0;33m'
        error = '\033[1;33m'
        debug = '\033[1;34m'
        reset = "\x1b[0m"

        formatter = "%(levelname)s - %(message)s"
        if record.levelno == logging.INFO:
            self._style._fmt = info + formatter + reset
        elif record.levelno == logging.WARNING:
            self._style._fmt = warning + formatter + reset
        elif record.levelno == logging.ERROR:
            self._style._fmt = error + formatter + reset
        elif record.levelno == logging.DEBUG:
            self._style._fmt = debug + '%(levelname)s [%(filename)s:%(lineno)s/%(funcName)s] %(message)s' + reset
        else:
            self._style._fmt = formatter
        return super().format(record)


def get_logger(logfile=None, debug=False):
    log = logging.getLogger(program_name)
    if log.hasHandlers():
        log.handlers.clear()

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(CustomConsoleFormatter())

    if logfile:
        try:
            log_dir = os.path.dirname(logfile)
            if log_dir and not os.path.exists(log_dir):
                os.makedirs(log_dir, exist_ok=True)
            file_handler = logging.handlers.RotatingFileHandler(
                filename=logfile, backupCount=2, maxBytes=10**7
            )
            file_handler.setFormatter(logging.Formatter(
                '%(asctime)s  %(levelname)-5s %(filename)-10s %(lineno)d %(funcName)-20s %(message)s'
            ))
            log.addHandler(file_handler)
        except Exception as e:
            print(f"Error setting up file logger '{logfile}': {e}. Logging to console only.")

    log.addHandler(console_handler)
    log.setLevel(logging.DEBUG if debug else logging.INFO)
    if logfile and not debug:
        console_handler.setLevel(logging.WARNING)
    log.propagate = False
    return log


# ------------------------------------------------------------------------------
def parser_add_arguments():
    parser = ArgumentParser(
        prog=program_name,
        description=textwrap.dedent('''\
                        Watches a directory (and its subdirectories) for new nfcapd files appearing,
                        streams them directly via nfcapd2rowbin into ClickHouse RowBinary.
                        '''),
        formatter_class=argparse.RawTextHelpFormatter,
    )

    parser.add_argument("-b", metavar="basedir", help="Base directory to watch for nfdump files", action="store")
    parser.add_argument("-d", metavar="database.table", help="ClickHouse <db>.<table> (default: test.testflows)", action="store")
    parser.add_argument("--host", metavar="host", help="ClickHouse hostname (default: localhost)", action="store")
    parser.add_argument("-u", "--user", metavar="user", help="ClickHouse username", action="store")
    parser.add_argument("-p", "--password", metavar="password", help="ClickHouse password", action="store")
    parser.add_argument("-j", metavar="# of workers", help="Number of concurrent files to process (default: 1)", action="store", default=1)
    parser.add_argument("-f", metavar='flowsrc', help="flowsrc integer id (default: 0)", action="store", default='')
    parser.add_argument("-c", metavar='config file', help="Load config from this file", action="store", default='')
    parser.add_argument("-l", metavar='log file', help="Log to file", action="store")
    parser.add_argument('-i', '--import', type=Path, help='nfcapd file(s) to convert and import', nargs='+', required=False, dest='imports')
    parser.add_argument('-n', help="Kept for CLI compatibility (unused with nfcapd2rowbin)", action="store_true")
    parser.add_argument("--converter-bin", metavar="path", help=f"Path to nfcapd2rowbin (default: {DEFAULT_CONVERTER_BIN})", default=None)
    parser.add_argument("--threads", metavar="N", type=int, help=f"Threads per nfcapd2rowbin process (default: {DEFAULT_CONVERTER_THREADS})", default=DEFAULT_CONVERTER_THREADS)
    parser.add_argument("--schema-file", metavar="path", help=f"SQL file for DB/table creation (default: {DEFAULT_SCHEMA_FILE})", default=None)
    parser.add_argument("--ch-max-retries", metavar="N", type=int, help="Max ClickHouse retries per file (0 = unlimited, default: 0)", default=0)
    parser.add_argument("--ch-retry-delay", metavar="sec", type=float, help="Initial retry delay in seconds (default: 5)", default=5.0)
    parser.add_argument("--ch-retry-max-delay", metavar="sec", type=float, help="Max retry delay in seconds (default: 60)", default=60.0)
    parser.add_argument("--debug", help="Show debug output", action="store_true")
    parser.add_argument("--status", help="Report live dynamic status to systemd (Status: line) or console", action="store_true")
    parser.add_argument("-V", "--version", help="Print version and exit", action="version", version=f'%(prog)s (version {VERSION})')
    return parser


# ------------------------------------------------------------------------------
def resolve_converter_bin(path_hint=None):
    candidates = [path_hint] if path_hint else [
        DEFAULT_CONVERTER_BIN,
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "nfcapd2rowbin"),
        shutil.which("nfcapd2rowbin"),
    ]
    for cand in candidates:
        if cand and os.path.isfile(cand) and os.access(cand, os.X_OK):
            return cand
    return None


def load_schema_sql(config, db_name: str, table_name: str, ttl_days) -> str:
    explicit_path = config.get('ch_schema_file')
    if explicit_path:
        if not os.path.isfile(explicit_path):
            raise FileNotFoundError(f"Configured schema file not found: {explicit_path}")
        schema_path = explicit_path
        logger.debug(f"Loading ClickHouse schema from configured file: {schema_path}")
        with open(schema_path, 'r', encoding='utf-8') as f:
            raw_sql = f.read()
    elif os.path.isfile(DEFAULT_SCHEMA_FILE):
        schema_path = DEFAULT_SCHEMA_FILE
        logger.debug(f"Loading ClickHouse schema from default file: {schema_path}")
        with open(schema_path, 'r', encoding='utf-8') as f:
            raw_sql = f.read()
    else:
        logger.warning(f"Schema file '{DEFAULT_SCHEMA_FILE}' not found. Using built-in hybrid schema fallback.")
        raw_sql = DEFAULT_SCHEMA_FALLBACK

    active_lines = [
        line for line in raw_sql.splitlines()
        if not line.lstrip().startswith('--')
    ]
    cleaned_sql = "\n".join(active_lines).strip()
    if not cleaned_sql:
        raise ValueError(f"Schema SQL is empty (everything commented out?) in {explicit_path or DEFAULT_SCHEMA_FILE}")

    return (
        cleaned_sql
        .replace('{db_name}', db_name)
        .replace('{table_name}', table_name)
        .replace('{ttl_days}', str(ttl_days))
    )


def cmd_env_from_config(config):
    cmd = ['clickhouse-client']
    if config.get('ch_host'):
        cmd.extend(['--host', config['ch_host']])
    if config.get('ch_secure'):
        cmd.append('--secure')
        if config.get('ch_verify') is False:
            cmd.append('--accept-invalid-certificate')

    new_env = dict(os.environ)
    if config.get('ch_user'):
        new_env['CLICKHOUSE_USER'] = config['ch_user']
    if config.get('ch_password'):
        new_env['CLICKHOUSE_PASSWORD'] = config['ch_password']

    return cmd, new_env


def ping_clickhouse(config):
    cmd, new_env = cmd_env_from_config(config)
    cmd.extend(['--query', 'SELECT 1'])
    try:
        proc = subprocess.run(cmd, env=new_env, capture_output=True, text=True, timeout=10, check=False)
        if proc.returncode == 0:
            return True, 0, ""
        err_text = (proc.stderr or "").strip()
        ch_code = extract_clickhouse_error_code(proc.returncode, err_text)
        return False, ch_code, err_text
    except subprocess.TimeoutExpired:
        return False, 209, "clickhouse-client SELECT 1 timed out"
    except Exception as e:
        return False, 210, str(e)


def create_db_and_table(config):
    if 'ch_table' not in config or '.' not in config['ch_table']:
        logger.error(f"Invalid or missing 'ch_table' in configuration: {config.get('ch_table')}. Cannot create table.")
        return False, False

    db_name, table_name = config['ch_table'].split('.', 1)
    ttl_days = config.get('ch_ttl', 365)

    try:
        db_create = load_schema_sql(config, db_name, table_name, ttl_days)
    except Exception as e:
        logger.error(f"Failed to load schema SQL for {config['ch_table']}: {e}")
        return False, False

    cmd, new_env = cmd_env_from_config(config)
    logger.info(f"Running setup for DB '{db_name}' and table '{table_name}'...")
    try:
        process = subprocess.run(cmd, input=db_create, env=new_env, capture_output=True, text=True, check=False, timeout=30)
        if process.returncode != 0:
            err_text = (process.stderr or "").strip()
            ch_code = extract_clickhouse_error_code(process.returncode, err_text)
            is_retryable = ch_code not in NON_RETRYABLE_CH_CODES
            log_fn = logger.warning if is_retryable else logger.error
            log_fn(f"clickhouse-client error during DB/Table setup for {config['ch_table']} (Code: {ch_code}): {err_text}")
            if process.stdout and process.stdout.strip():
                log_fn(f"STDOUT: {process.stdout.strip()}")
            return False, is_retryable
        if process.stderr and process.stderr.strip():
            logger.warning(f"clickhouse-client stderr on DB/Table setup: {process.stderr.strip()}")
        else:
            logger.debug("DB/Table setup command executed.")
        config['_table_ready'] = True
        return True, False
    except FileNotFoundError:
        logger.critical("CRITICAL ERROR: 'clickhouse-client' command not found in PATH.")
        sys.exit("Fatal: clickhouse-client not found")
    except subprocess.TimeoutExpired:
        logger.warning(f"Timeout during DB/Table setup for {config['ch_table']}. Will retry later.")
        return False, True
    except Exception as e:
        logger.error(f"Error creating database.table {config['ch_table']} : {e}", exc_info=True)
        return False, True


def _run_pipe_once(src_file: str, config):
    converter_bin = config['converter_bin']
    threads = int(config.get('converter_threads', DEFAULT_CONVERTER_THREADS))
    flowsrc = str(config['flowsrc'])

    if '.' in config['ch_table']:
        db_name, tbl_name = config['ch_table'].split('.', 1)
        table_sql = f"`{db_name}`.`{tbl_name}`"
    else:
        table_sql = config['ch_table']

    insert_query = (
        f"INSERT INTO {table_sql} "
        f"(`ts`,`te`,`sa`,`da`,`sp`,`dp`,`pr`,`ipkt`,`ibyt`,`nsa`,`in`,`out`,`exid`,`flowsrc`) "
        f"FORMAT RowBinary"
    )

    conv_cmd = [
        converter_bin,
        '-r', src_file,
        '--flowsrc', flowsrc,
        '--threads', str(threads),
        '--stats',
    ]

    ch_cmd, new_env = cmd_env_from_config(config)
    ch_cmd.extend(['--query', insert_query])

    logger.debug(f"Running pipe: {' '.join(conv_cmd)} | {' '.join(ch_cmd)}")

    p_conv = None
    p_ch = None
    try:
        p_conv = subprocess.Popen(conv_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        p_ch = subprocess.Popen(ch_cmd, env=new_env, stdin=p_conv.stdout, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        p_conv.stdout.close()

        conv_stderr_chunks = []

        def _drain_stderr():
            try:
                conv_stderr_chunks.append(p_conv.stderr.read())
            except Exception:
                pass

        t_err = threading.Thread(target=_drain_stderr, daemon=True)
        t_err.start()

        ch_stdout, ch_stderr = p_ch.communicate()
        conv_rc = p_conv.wait()
        t_err.join(timeout=2.0)

        conv_err_text = b"".join(conv_stderr_chunks).decode('utf-8', errors='replace').strip()
        ch_err_text = ch_stderr.decode('utf-8', errors='replace').strip() if ch_stderr else ""
        ch_out_text = ch_stdout.decode('utf-8', errors='replace').strip() if ch_stdout else ""

        return conv_rc, conv_err_text, p_ch.returncode, ch_err_text, ch_out_text
    finally:
        for proc in (p_conv, p_ch):
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=3)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass


# ------------------------------------------------------------------------------
def convert(src_file: str, config, status_tracker=None):
    if not os.path.isfile(src_file):
        logger.warning(f"File disappeared before processing (deleted/moved?): {src_file}")
        return {
            'src': src_file,
            'total_duration': 0.0,
            'stats': '',
            'empty': False,
            'missing': True,
        }

    max_retries = int(config.get('ch_max_retries', 0))
    initial_delay = float(config.get('ch_retry_initial_delay', 5.0))
    max_delay = float(config.get('ch_retry_max_delay', 60.0))

    attempt = 0
    while not sig_received:
        if not os.path.isfile(src_file):
            logger.warning(f"File disappeared before attempt #{attempt + 1}: {src_file}")
            return {
                'src': src_file,
                'total_duration': 0.0,
                'stats': '',
                'empty': False,
                'missing': True,
            }

        attempt += 1

        if attempt > 1:
            ping_ok, ping_code, ping_err = ping_clickhouse(config)
            if not ping_ok:
                if ping_code in NON_RETRYABLE_CH_CODES:
                    logger.error(f"Non-retryable ClickHouse error on ping for {src_file} (Code: {ping_code}): {ping_err}")
                    return None
                if max_retries > 0 and attempt > max_retries:
                    logger.error(f"Exhausted {max_retries} ClickHouse retries waiting for server on {src_file}. Last error (Code: {ping_code}): {ping_err}")
                    return None

                delay = min(max_delay, initial_delay * (2 ** min(attempt - 2, 6)))
                if attempt <= 5 or attempt % 5 == 0:
                    logger.warning(
                        f"ClickHouse still unavailable for {os.path.basename(src_file)} "
                        f"(attempt #{attempt}, Code: {ping_code}): {ping_err}. Retrying in {delay:.0f}s..."
                    )
                if status_tracker:
                    status_tracker.on_waiting_ch(src_file, attempt, time.time() + delay, f"Code {ping_code}")
                if _interruptible_sleep(delay):
                    return None
                continue

        if not config.get('_table_ready'):
            with _table_init_lock:
                if not config.get('_table_ready'):
                    tbl_ok, tbl_retryable = create_db_and_table(config)
                    if not tbl_ok and not tbl_retryable:
                        return None
                    if not tbl_ok and tbl_retryable:
                        if max_retries > 0 and attempt > max_retries:
                            logger.error(f"Exhausted {max_retries} retries during table setup for {src_file}.")
                            return None
                        delay = min(max_delay, initial_delay * (2 ** min(attempt - 1, 6)))
                        if status_tracker:
                            status_tracker.on_waiting_ch(src_file, attempt, time.time() + delay, "Table setup")
                        if _interruptible_sleep(delay):
                            return None
                        continue

        if status_tracker:
            status_tracker.on_started(src_file)

        start_attempt = time.time()
        if attempt == 1:
            logger.info(f'converting {src_file}')
        else:
            logger.info(f'retrying {src_file} (attempt #{attempt})')

        conv_rc, conv_err_text, ch_rc, ch_err_text, ch_out_text = _run_pipe_once(src_file, config)

        if conv_rc != 0:
            if sig_received:
                logger.info(f"Conversion interrupted by shutdown signal for {src_file}")
                return None
            if not os.path.isfile(src_file):
                logger.warning(f"File disappeared during conversion: {src_file}")
                return {
                    'src': src_file,
                    'total_duration': time.time() - start_attempt,
                    'stats': '',
                    'empty': False,
                    'missing': True,
                }
            logger.error(f"nfcapd2rowbin failed for {src_file} (Code: {conv_rc}): {conv_err_text}")
            if ch_err_text:
                logger.error(f"clickhouse-client STDERR: {ch_err_text}")
            return None

        if ch_rc == 0:
            if ch_err_text:
                logger.warning(f"clickhouse-client stderr on successful INSERT for {src_file}: {ch_err_text}")
            return {
                'src': src_file,
                'total_duration': time.time() - start_attempt,
                'stats': conv_err_text,
                'empty': False,
                'missing': False,
            }

        ch_code = extract_clickhouse_error_code(ch_rc, ch_err_text)

        if ch_code == 108 and "0 flow records" in conv_err_text:
            return {
                'src': src_file,
                'total_duration': time.time() - start_attempt,
                'stats': conv_err_text,
                'empty': True,
                'missing': False,
            }

        if ch_code in NON_RETRYABLE_CH_CODES:
            logger.error(f"Non-retryable ClickHouse error for {src_file} (Code: {ch_code}):")
            if ch_err_text:
                logger.error(f"STDERR: {ch_err_text}")
            if ch_out_text:
                logger.error(f"STDOUT: {ch_out_text}")
            return None

        if sig_received:
            return None

        if max_retries > 0 and attempt > max_retries:
            logger.error(f"Exhausted {max_retries} ClickHouse retries for {src_file} (last Code: {ch_code}):")
            if ch_err_text:
                logger.error(f"STDERR: {ch_err_text}")
            if ch_out_text:
                logger.error(f"STDOUT: {ch_out_text}")
            return None

        delay = min(max_delay, initial_delay * (2 ** min(attempt - 1, 6)))
        short_err = ch_err_text.splitlines()[0] if ch_err_text else f"exit code {ch_rc}"
        if attempt <= 5 or attempt % 5 == 0:
            logger.warning(
                f"ClickHouse error during INSERT for {os.path.basename(src_file)} "
                f"(attempt #{attempt}, Code: {ch_code}): {short_err}. Retrying in {delay:.0f}s..."
            )
        if status_tracker:
            status_tracker.on_waiting_ch(src_file, attempt, time.time() + delay, f"Code {ch_code}")

        if _interruptible_sleep(delay):
            return None

    return None


###############################################################################
def main():
    global sig_received, logger

    def signal_handler(signum, frame):
        global sig_received
        sig_received = True
        signame = signal.Signals(signum).name
        logger.info(f'Signal {signame} received. Exiting gracefully.')

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = parser_add_arguments()
    args = parser.parse_args()

    if not args.c and not args.b and not args.imports:
        sys.stderr.write("Error: No basedir or imports provided. Provide either a basedir, imports or a configuration file\n")
        parser.print_help(sys.stderr)
        sys.exit(1)

    logfile = args.l
    watches = []
    workers = max(1, int(args.j))
    flowsrc_default_cli = args.f if args.f else '0'
    db_tbl_default_cli = args.d if args.d else 'test.testflows'

    if not args.c:
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (CLI mode) ---")

    if args.b and not os.path.isdir(args.b):
        if logger and logger.hasHandlers():
            logger.error(f"Directory to watch ({args.b}) not found or not a directory")
        else:
            print(f"ERROR: Directory to watch ({args.b}) not found or not a directory")
        sys.exit(2)

    if args.b:
        bin_path = resolve_converter_bin(args.converter_bin)
        if not bin_path:
            logger.critical(f"Converter binary not found (checked {args.converter_bin or DEFAULT_CONVERTER_BIN}).")
            sys.exit(1)
        watches.append({
            'watchdir': args.b,
            'flowsrc': flowsrc_default_cli,
            'ch_host': args.host,
            'ch_secure': False,
            'ch_verify': True,
            'ch_user': args.user,
            'ch_password': args.password,
            'ch_table': db_tbl_default_cli,
            'ch_ttl': 365,
            'ch_schema_file': args.schema_file,
            'workers': workers,
            'converter_bin': bin_path,
            'converter_threads': args.threads,
            'ch_max_retries': args.ch_max_retries,
            'ch_retry_initial_delay': args.ch_retry_delay,
            'ch_retry_max_delay': args.ch_retry_max_delay,
            'stability_delay_seconds': 5,
            'stability_max_checks': 10,
            'stability_check_interval_seconds': 1.0,
            '_table_ready': False,
        })

    if args.c:
        if not os.path.isfile(args.c):
            sys.stderr.write(f"Error: Configuration file not found: {args.c}\n")
            sys.exit(2)

        config_parser = configparser.ConfigParser()
        config_parser.read(args.c)

        logfile_cfg_default = config_parser.get('DEFAULT', 'logfile', fallback=logfile)
        if logfile_cfg_default != logfile:
            logfile = logfile_cfg_default

        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (Config mode: {args.c}) ---")

        watches = []
        for section in config_parser.sections():
            if section == 'DEFAULT':
                continue
            try:
                watch_config = dict(config_parser[section])
                watch_config['flowsrc'] = section

                try:
                    flowsrc_int = int(section)
                    if not (0 <= flowsrc_int <= 65535):
                        raise ValueError("out of UInt16 range (0..65535)")
                except ValueError as ve:
                    logger.warning(f"Config Warning: Section name [{section}] must be a valid integer (0..65535) for flowsrc ({ve}). Skipping watch.")
                    continue

                watch_config['stability_delay_seconds'] = config_parser.getint(section, 'stability_delay_seconds', fallback=5)
                watch_config['stability_max_checks'] = config_parser.getint(section, 'stability_max_checks', fallback=10)
                watch_config['stability_check_interval_seconds'] = config_parser.getfloat(section, 'stability_check_interval_seconds', fallback=1.0)

                if 'watchdir' not in watch_config or not os.path.isdir(watch_config['watchdir']):
                    logger.warning(f"Config Warning: 'watchdir' missing or invalid in section [{section}] of {args.c}. Skipping watch.")
                    continue
                if 'ch_table' not in watch_config:
                    logger.warning(f"Config Warning: 'ch_table' missing in section [{section}] of {args.c}. Skipping watch.")
                    continue

                bin_hint = args.converter_bin or config_parser.get(section, 'converter_bin', fallback=None)
                bin_path = resolve_converter_bin(bin_hint)
                if not bin_path:
                    logger.error(f"Converter binary not found for section [{section}] (hint: {bin_hint or DEFAULT_CONVERTER_BIN}). Skipping watch.")
                    continue
                watch_config['converter_bin'] = bin_path
                watch_config['converter_threads'] = config_parser.getint(section, 'converter_threads', fallback=args.threads)

                watch_config['ch_host'] = config_parser.get(section, 'ch_host', fallback=None)
                watch_config['ch_user'] = config_parser.get(section, 'ch_user', fallback=None)
                watch_config['ch_password'] = config_parser.get(section, 'ch_password', fallback=None)
                watch_config['ch_ttl'] = config_parser.getint(section, 'ch_ttl', fallback=365)
                watch_config['ch_schema_file'] = args.schema_file or config_parser.get(section, 'ch_schema_file', fallback=None)
                watch_config['workers'] = config_parser.getint(section, 'workers', fallback=workers)
                watch_config['ch_secure'] = config_parser.getboolean(section, 'ch_secure', fallback=False)
                watch_config['ch_verify'] = config_parser.getboolean(section, 'ch_verify', fallback=True)
                watch_config['ch_max_retries'] = config_parser.getint(section, 'ch_max_retries', fallback=args.ch_max_retries)
                watch_config['ch_retry_initial_delay'] = config_parser.getfloat(section, 'ch_retry_initial_delay', fallback=args.ch_retry_delay)
                watch_config['ch_retry_max_delay'] = config_parser.getfloat(section, 'ch_retry_max_delay', fallback=args.ch_retry_max_delay)
                watch_config['_table_ready'] = False

                watches.append(watch_config)

            except (KeyError, configparser.NoOptionError) as e:
                logger.warning(f"Config Warning: Missing or invalid key/option '{e}' in section [{section}] of {args.c}")
            except ValueError as e:
                logger.warning(f"Config Warning: Invalid value in section [{section}] of {args.c}: {e}")

        if watches:
            workers_from_config = [w.get('workers') for w in watches if w.get('workers') is not None]
            if workers_from_config:
                workers = max(1, max(workers_from_config))

    if not logger or not logger.hasHandlers():
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (Fallback logger init) ---")

    if len(watches) == 0 and not args.imports:
        logger.error("No directories to watch or files to import, exiting.")
        sys.exit(1)

    if args.imports:
        flowsrc_for_import = args.f if args.f else '0'
        try:
            flowsrc_int = int(flowsrc_for_import)
            if not (0 <= flowsrc_int <= 65535):
                raise ValueError("out of range 0..65535")
        except ValueError:
            logger.error(f"Flowsrc ('-f' or default) must be integer 0..65535. Got: '{flowsrc_for_import}'")
            sys.exit(1)

        bin_path = resolve_converter_bin(args.converter_bin)
        if not bin_path:
            logger.critical(f"Converter binary not found (checked {args.converter_bin or DEFAULT_CONVERTER_BIN}).")
            sys.exit(1)

        logger.info(f"Specified files to import into '{db_tbl_default_cli}' with flowsrc='{flowsrc_for_import}':")

        config_for_import = {
            'ch_host': args.host,
            'ch_secure': False,
            'ch_verify': True,
            'ch_user': args.user,
            'ch_password': args.password,
            'ch_table': db_tbl_default_cli,
            'flowsrc': flowsrc_for_import,
            'ch_ttl': 365,
            'ch_schema_file': args.schema_file,
            'converter_bin': bin_path,
            'converter_threads': args.threads,
            'ch_max_retries': args.ch_max_retries,
            'ch_retry_initial_delay': args.ch_retry_delay,
            'ch_retry_max_delay': args.ch_retry_max_delay,
            '_table_ready': False,
        }
        create_db_and_table(config_for_import)

        all_files_paths = [f for f in args.imports if f.is_file()]
        import_files_str_list = [str(f) for f in all_files_paths if re.fullmatch(r'nfcapd\.\d{12}', f.name)]

        skipped_files_count = len(all_files_paths) - len(import_files_str_list)
        if skipped_files_count > 0:
            logger.warning(f"Skipped {skipped_files_count} files that did not match 'nfcapd.YYYYMMDDHHMM' or were not files.")

        logger.info(pprint.pformat(import_files_str_list))
        logger.info(f"{len(import_files_str_list)} files to import")
        total_to_process = len(import_files_str_list)
        if total_to_process == 0:
            logger.warning("No valid nfcapd files found in the import list.")
            sys.exit(0)

        processed_count = 0
        failed_count = 0
        import_lock = threading.Lock()
        status_tracker = StatusTracker(workers=workers, enabled=args.status)
        executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="import")

        def submit_next_import_locked():
            if not sig_received and import_files_str_list:
                imp = import_files_str_list.pop(0)
                status_tracker.on_queued(imp)
                status_tracker.set_extra_queue(len(import_files_str_list))
                fut = executor.submit(convert, imp, config_for_import, status_tracker)
                fut.add_done_callback(lambda f, f_cap=imp: on_import_done(f, f_cap))
            else:
                status_tracker.set_extra_queue(len(import_files_str_list))

        def on_import_done(fut, original_file):
            nonlocal processed_count, failed_count
            ok = False
            empty = False
            missing = False
            dur = None
            try:
                res = fut.result()
                if res:
                    ok = True
                    empty = bool(res.get('empty', False))
                    missing = bool(res.get('missing', False))
                    dur = res.get('total_duration', 0)
                    if missing:
                        pass
                    elif empty:
                        logger.info(f"Skipped empty import: {res.get('src', original_file)} (0 flow records)")
                    else:
                        logger.info(f"Completed import: {res.get('src', original_file)} in {dur:.2f}s")
                        if res.get('stats'):
                            logger.info(f"\t {res['stats']}")
                else:
                    if not sig_received:
                        logger.warning(f"Import worker failed for {original_file}.")
            except Exception as err:
                logger.error(f"Error importing {original_file}: {err}", exc_info=True)

            status_tracker.on_completed(original_file, duration=dur, ok=ok, empty=empty, missing=missing)
            with import_lock:
                if not ok:
                    failed_count += 1
                processed_count += 1
                logger.info(f"{len(import_files_str_list)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")
                submit_next_import_locked()
                if not import_files_str_list and processed_count == total_to_process:
                    logger.info("All import tasks finished.")

        with import_lock:
            init_sub_nr = min(workers, len(import_files_str_list))
            logger.info(f"Submitting initial {init_sub_nr} import tasks...")
            for _ in range(init_sub_nr):
                submit_next_import_locked()

        sd_notify("READY=1")
        status_tracker.update(force=True)

        try:
            while not sig_received:
                with import_lock:
                    if processed_count >= total_to_process:
                        break
                time.sleep(1)
                if status_tracker.enabled and status_tracker.has_active_work():
                    status_tracker.update()
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt during import wait loop.")
            sig_received = True
        finally:
            logger.info("Import loop finished or interrupted. Shutting down executor.")
            sd_notify("STOPPING=1\nSTATUS=Stopping...")
            executor.shutdown(wait=True)
            logger.info(f"Import finished. Total attempted: {processed_count}, Succeeded: {processed_count - failed_count}, Failed: {failed_count}")

    else:
        status_tracker = StatusTracker(workers=workers, enabled=args.status, watch_count=len(watches))
        logger.info(f"Initializing thread executor with {workers} worker(s) for watch mode (RowBinary pipe + ClickHouse retry)")
        executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ingest")
        observer = Observer()
        handlers_list = []

        for watch_idx, watch_conf_item in enumerate(watches):
            logger.info(f"Setting up watch #{watch_idx + 1} for directory: {watch_conf_item['watchdir']}")
            create_db_and_table(watch_conf_item)

            event_handler = Handler(executor, watch_conf_item, status_tracker=status_tracker)
            handlers_list.append(event_handler)
            observer.schedule(event_handler, watch_conf_item['watchdir'], recursive=True)
            logger.info(
                f"Watching {watch_conf_item['watchdir']} "
                f"(flowsrc='{watch_conf_item['flowsrc']}', converter='{watch_conf_item['converter_bin']}', "
                f"threads={watch_conf_item['converter_threads']}, ch_max_retries={watch_conf_item['ch_max_retries']}) "
                f"for table '{watch_conf_item['ch_table']}'"
            )

        observer.start()
        sd_notify("READY=1")
        status_tracker.update(force=True)

        try:
            while not sig_received:
                time.sleep(1)
                if status_tracker.enabled and status_tracker.has_active_work():
                    status_tracker.update()
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt during observer loop.")
            sig_received = True
        finally:
            logger.info("Stopping observer and shutting down executor (watch mode)...")
            sd_notify("STOPPING=1\nSTATUS=Stopping...")
            for h in handlers_list:
                h.stop()
            observer.stop()
            observer.join()
            executor.shutdown(wait=True)
            logger.info("Observer stopped, executor closed. Exiting.")


###############################################################################
if __name__ == '__main__':
    main()
