#! /usr/bin/env python3
import os

os.environ.setdefault("POLARS_MAX_THREADS", "4")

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
import tempfile
import subprocess
import threading
import socket
import multiprocessing
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re

import polars as pl
from polars.exceptions import PolarsError

from watchdog.observers import Observer
from watchdog.events import RegexMatchingEventHandler

program_name = os.path.basename(__file__)
VERSION = "0.2.12"
logger = logging.getLogger(program_name)

sig_received = False

TEMP_FILE_PREFIX = "nfdump2ch_"
TEMP_FILE_RE = re.compile(r'^nfdump2ch_(\d+)_.*\.(?:csv|parquet)$')


###############################################################################
def _is_pid_running_script(pid: int) -> bool:
    """
    Returns True if `pid` is currently alive and appears to be a Python/nfdump2clickhouse process.
    Prevents removing temp files of another running instance (e.g., manual --import).
    """
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True

    proc_cmdline = f"/proc/{pid}/cmdline"
    if os.path.exists(proc_cmdline):
        try:
            with open(proc_cmdline, "rb") as f:
                cmdline = f.read().decode("utf-8", errors="replace").lower()
            return ("python" in cmdline) or ("nfdump2clickhouse" in cmdline)
        except OSError:
            return os.path.exists(f"/proc/{pid}")

    if not os.path.exists("/proc"):
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True

    return False


def cleanup_stale_temp_files(temp_dirs):
    """
    Scans given temp directories for orphaned `nfdump2ch_<pid>_*.{csv,parquet}` files
    belonging to dead processes and deletes them.
    """
    unique_dirs = {os.path.abspath(d or tempfile.gettempdir()) for d in temp_dirs}
    removed_count = 0
    freed_bytes = 0

    for directory in unique_dirs:
        if not os.path.isdir(directory):
            continue
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    match = TEMP_FILE_RE.match(entry.name)
                    if not match:
                        continue
                    owner_pid = int(match.group(1))
                    if _is_pid_running_script(owner_pid):
                        continue

                    try:
                        size_bytes = entry.stat(follow_symlinks=False).st_size
                        os.remove(entry.path)
                        removed_count += 1
                        freed_bytes += size_bytes
                        logger.info(
                            f"Cleaned up stale temp file '{entry.path}' "
                            f"({size_bytes / (1024 * 1024):.1f} MB) from dead PID {owner_pid}"
                        )
                    except FileNotFoundError:
                        pass
                    except OSError as e:
                        logger.warning(f"Failed to remove stale temp file '{entry.path}': {e}")
        except OSError as e:
            logger.warning(f"Failed to scan temp directory '{directory}' for stale files: {e}")

    if removed_count > 0:
        logger.info(
            f"Stale temp cleanup summary: removed {removed_count} file(s), "
            f"freed {freed_bytes / (1024 * 1024):.1f} MB"
        )


###############################################################################
def sd_notify(message: str) -> bool:
    """
    Sends a notification message to systemd via NOTIFY_SOCKET (if running under systemd).
    Uses Python stdlib only, fails silently if socket is unavailable.
    """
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
    """
    Thread-safe tracker for live service status (stability checks, active workers,
    queued files, and completed counters). Reports via systemd STATUS= or console.
    """
    def __init__(self, workers=1, enabled=False, watch_count=0):
        self.workers = max(1, int(workers))
        self.enabled = enabled
        self.watch_count = watch_count
        self.has_systemd_socket = bool(os.environ.get("NOTIFY_SOCKET"))

        self._lock = threading.Lock()
        self.checking = {}
        self.in_pool = {}
        self.extra_queued = 0
        self.done_ok = 0
        self.done_err = 0
        self.last_result = ""
        self._last_sent_text = ""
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
        self.update()

    def on_submitted(self, filepath: str):
        with self._lock:
            self.checking.pop(filepath, None)
            self.in_pool[filepath] = time.time()
        self.update()

    def on_completed(self, filepath: str, duration: float = None, ok: bool = True):
        name = os.path.basename(filepath) if filepath else "?"
        with self._lock:
            self.in_pool.pop(filepath, None)
            if ok:
                self.done_ok += 1
                self.last_result = f"{name} ({duration:.1f}s)" if duration is not None else name
            else:
                self.done_err += 1
                self.last_result = f"{name} (FAILED)"
        self.update()

    def has_active_work(self) -> bool:
        with self._lock:
            return bool(self.in_pool or self.checking or self.extra_queued)

    def _build_status_text_locked(self) -> str:
        now = time.time()
        stats = f"Done: {self.done_ok} (err: {self.done_err})"

        if self.in_pool:
            items = list(self.in_pool.items())
            running = items[:self.workers]
            queued = max(0, len(items) - self.workers) + self.extra_queued

            running_desc = [
                f"{os.path.basename(path)} ({int(now - ts)}s)"
                for path, ts in running
            ]
            parts = [f"Processing: {', '.join(running_desc)}"]
            if queued > 0:
                parts.append(f"Queue: {queued}")
            if self.checking:
                parts.append(f"Stability check: {len(self.checking)}")
            parts.append(stats)
            return " | ".join(parts)

        if self.checking:
            names = [os.path.basename(p) for p in list(self.checking.keys())[:2]]
            suffix = f" (+{len(self.checking) - 2})" if len(self.checking) > 2 else ""
            parts = [f"Stability check ({len(self.checking)}): {', '.join(names)}{suffix}"]
            if self.extra_queued > 0:
                parts.append(f"Queue: {self.extra_queued}")
            parts.append(stats)
            return " | ".join(parts)

        if self.extra_queued > 0:
            return f"Queued: {self.extra_queued} | {stats}"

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
            if not force and not changed and (now - self._last_console_ts < 5.0):
                return
            self._last_sent_text = text

        if self.has_systemd_socket:
            sd_notify(f"STATUS={text}")
        else:
            if changed or force or (time.time() - self._last_console_ts >= 15.0):
                self._last_console_ts = time.time()
                logger.info(f"[STATUS] {text}")


###############################################################################
class Handler(RegexMatchingEventHandler):

    def __init__(self, pool, config, status_tracker=None):
        super().__init__(regexes=[r'.*/nfcapd\.\d{12}$'],
                         ignore_directories=True)
        self.config = config
        self.pool = pool
        self.status_tracker = status_tracker

        self.stability_delay = int(config.get('stability_delay_seconds', 5))
        self.stability_checks = int(config.get('stability_max_checks', 10))
        self.check_interval = float(config.get('stability_check_interval_seconds', 1.0))

        self.processing_files = set()
        self._lock = threading.Lock()
        self._stability_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="stability")
        self._stopped = False

    def stop(self):
        self._stopped = True
        self._stability_executor.shutdown(wait=False, cancel_futures=True)

    def _remove_from_processing(self, filepath, context=""):
        with self._lock:
            if filepath in self.processing_files:
                self.processing_files.remove(filepath)
                logger.debug(f"Removed {filepath} from processing_files set ({context}).")
            else:
                logger.debug(f"File {filepath} was not in processing_files set ({context}).")

    def completed_callback(self, result, original_source_file):
        total_duration = None
        if result:
            total_duration = result.get(
                'total_duration',
                result.get('toCSV', 0) + result.get('toParquet', 0) + result.get('toCH', 0)
            )
            logger.info(f"Completed: {result['src']} in {total_duration:.2f} seconds")
            logger.info(
                f"\t to CSV: {result['toCSV']:.2f}s, "
                f"to Parquet: {result['toParquet']:.2f}s, "
                f"CH ingest: {result['toCH']:.2f}s"
            )
        else:
            logger.warning(f"Completed callback received None result for {original_source_file}.")

        self._remove_from_processing(original_source_file, "after completion")
        if self.status_tracker:
            self.status_tracker.on_completed(
                original_source_file,
                duration=total_duration,
                ok=bool(result)
            )

    def error_callback(self, error, original_source_file):
        logger.error(f"Error from worker pool for {original_source_file}: {error}", exc_info=True)
        self._remove_from_processing(original_source_file, "after error")
        if self.status_tracker:
            self.status_tracker.on_completed(original_source_file, ok=False)

    def _check_stability_and_submit(self, source_file):
        logger.debug(f"Checking stability for {source_file}...")
        last_mtime = -1
        stable_since = -1
        checks_done = 0
        submitted_to_pool = False

        try:
            while checks_done < self.stability_checks and not self._stopped and not sig_received:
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
                        logger.debug(
                            f"[{checks_done}/{self.stability_checks}] Initial mtime for "
                            f"{os.path.basename(source_file)}: {last_mtime}"
                        )
                    elif current_mtime != last_mtime:
                        logger.debug(
                            f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} "
                            f"modified again (mtime: {current_mtime}). Resetting stability timer."
                        )
                        last_mtime = current_mtime
                        stable_since = now
                    else:
                        stable_duration = now - stable_since
                        logger.debug(
                            f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} "
                            f"mtime stable ({current_mtime}) for {stable_duration:.2f}s."
                        )
                        if stable_duration >= self.stability_delay:
                            if self._stopped or sig_received:
                                return
                            logger.info(
                                f"File {os.path.basename(source_file)} is stable for "
                                f"{stable_duration:.2f}s (>= {self.stability_delay}s). Submitting."
                            )
                            self.pool.apply_async(
                                convert,
                                args=(source_file, self.config),
                                callback=lambda res, sf_captured=source_file: self.completed_callback(res, sf_captured),
                                error_callback=lambda err, sf_captured=source_file: self.error_callback(err, sf_captured)
                            )
                            submitted_to_pool = True
                            if self.status_tracker:
                                self.status_tracker.on_submitted(source_file)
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
                    f"{self.stability_checks} checks ({self.stability_checks * self.check_interval:.1f}s max wait). "
                    f"Skipping submission."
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
        logger.debug(f'Received moved event - {event.dest_path}')
        self._schedule_stability_check(event.dest_path, "move")

    def on_created(self, event):
        logger.debug(f'Received created event - {event.src_path}')
        self._schedule_stability_check(event.src_path, "create")

    def dispatch(self, event):
        try:
            super().dispatch(event)
        except TypeError as te:
            logger.error(f'TypeError on dispatch event: {te} | Event: {event}')
        except Exception as e:
            logger.error(f'Unexpected error during event dispatch: {e}', exc_info=True)
            logger.error(f'Event Object causing error: {event}')


###############################################################################
class ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        print('\n\033[1;33mError: {}\x1b[0m\n'.format(message))
        self.print_help(sys.stderr)
        self.exit(2)


###############################################################################
class CustomConsoleFormatter(logging.Formatter):
    """
        Log facility format
    """
    def format(self, record):
        info = ''
        warning = '\033[0;33m'
        error = '\033[1;33m'
        debug = '\033[1;34m'
        reset = "\x1b[0m"

        formatter = "%(levelname)s - %(message)s"
        if record.levelno == logging.INFO:
            log_fmt = info + formatter + reset
            self._style._fmt = log_fmt
        elif record.levelno == logging.WARNING:
            log_fmt = warning + formatter + reset
            self._style._fmt = log_fmt
        elif record.levelno == logging.ERROR:
            log_fmt = error + formatter + reset
            self._style._fmt = log_fmt
        elif record.levelno == logging.DEBUG:
            formatter = '%(levelname)s [%(filename)s:%(lineno)s/%(funcName)s] %(message)s'
            log_fmt = debug + formatter + reset
            self._style._fmt = log_fmt
        else:
            self._style._fmt = formatter

        return super().format(record)


###############################################################################
# Subroutines
def get_logger(logfile=None, debug=False):
    log = logging.getLogger(program_name)

    if log.hasHandlers():
        log.handlers.clear()

    console_handler = logging.StreamHandler()
    console_formatter = CustomConsoleFormatter()
    console_handler.setFormatter(console_formatter)

    if logfile:
        try:
            log_dir = os.path.dirname(logfile)
            if log_dir and not os.path.exists(log_dir):
                os.makedirs(log_dir, exist_ok=True)
                print(f"Created log directory: {log_dir}")

            file_handler = logging.handlers.RotatingFileHandler(
                filename=logfile, backupCount=2, maxBytes=10**7
            )
            file_formatter = logging.Formatter(
                '%(asctime)s  %(levelname)-5s %(filename)-10s %(lineno)d %(funcName)-20s %(message)s'
            )
            file_handler.setFormatter(file_formatter)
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
                         converts them to parquet and inserts into clickhouse.

                        Only files named 'nfcapd.YYYYMMDDHHMM' are picked up, thereby effectively ignoring files currently being generated by the nfdump tools.
                        '''),
        formatter_class=argparse.RawTextHelpFormatter,
    )

    parser.add_argument("-b", metavar="basedir",
                        help="Base directory to watch for nfdump files\n",
                        action="store")

    parser.add_argument("-d", metavar="database.table",
                        help="Database and table to use, specified as <db>.<table>.\nDefault is test.testflows if not specified\n",
                        action="store")

    parser.add_argument("--host", metavar="host",
                        help="Clickhouse hostname.\nDefault is localhost\n",
                        action="store")

    parser.add_argument("-u", "--user", metavar="user",
                        help="Username for clickhouse-client to use for authenticating to clickhouse.\nDefault is not to use any username (equal to the 'default' user)\n",
                        action="store")

    parser.add_argument("-p", "--password", metavar="password",
                        help="Password for clickhouse-client to use for authenticating to clickhouse.\nDefault is not to use any password (the default user is passwordless)\n",
                        action="store")

    parser.add_argument("-j", metavar="# of workers",
                        help="Number of workers (processes) to start for conversion.\nDefaults to 1 if not specified.\n",
                        action="store", default=1)

    parser.add_argument("-f", metavar='flowsrc',
                        help="Additional flowsrc name stored in the flowsrc column\n",
                        action="store", default='')

    parser.add_argument("-c", metavar='config file',
                        help="load config from this file.\nIf a config file is specified then all\nother command line options are ignored\n",
                        action="store", default='')

    parser.add_argument("-l", metavar='log file',
                        help="Log to the specified file instead\nof logging to console.\n",
                        action="store")

    parser.add_argument('-i', '--import',
                        type=Path,
                        help='nfcapd file(s) to convert and import, globbing supported',
                        nargs='+', required=False,
                        dest='imports')

    parser.add_argument('-n',
                        help=textwrap.dedent('''\
                        nfdump version newer than 1.7.4 use a different default csv output format
                        in which case a format string must be used for conversion to csv.
                        If you get errors along the lines of:
                        'ERROR - CSV parse error: Expected 48 columns, got 10'
                        try again with this argument supplied.
                        '''),
                        action="store_true")

    parser.add_argument("--debug",
                        help="show debug output",
                        action="store_true")

    parser.add_argument("--status",
                        help="report live dynamic status to systemd (Status: line in systemctl status) or console",
                        action="store_true")

    parser.add_argument("-V", "--version",
                        help="print version and exit",
                        action="version",
                        version='%(prog)s (version {})'.format(VERSION))

    return parser


# ------------------------------------------------------------------------------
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


# ------------------------------------------------------------------------------
def create_db_and_table(config):
    if 'ch_table' not in config or '.' not in config['ch_table']:
        logger.error(f"Invalid or missing 'ch_table' in configuration: {config.get('ch_table')}. Cannot create table.")
        return

    db_name, table_name = config['ch_table'].split('.', 1)
    ttl_days = config.get('ch_ttl', 365)

    db_create = f"CREATE DATABASE IF NOT EXISTS `{db_name}`;"
    db_create += f"""
        CREATE TABLE IF NOT EXISTS `{db_name}`.`{table_name}`
        (
            `ts` DateTime DEFAULT 0,
            `te` DateTime DEFAULT 0,
            `sa` IPv4,
            `da` IPv4,
            `sp` UInt16 DEFAULT 0,
            `dp` UInt16 DEFAULT 0,
            `pr` UInt8,
            `ipkt` UInt64,
            `ibyt` UInt64,
            `nsa` IPv4,     -- Real Source Address
            `in` UInt16 DEFAULT 0,            -- Input Interface
            `out` UInt16 DEFAULT 0,           -- Output Interface
            `exid` UInt16 DEFAULT 0,          -- Exporter ID
            `flowsrc` UInt16 DEFAULT 0  -- Source label id from config
        )
        ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(ts)             -- Partition by day
        PRIMARY KEY (ts, te, sa, da, dp)      -- Primary key
        ORDER BY (ts, te, sa, da, dp, sp)     -- Order by
        TTL te + toIntervalDay({ttl_days})    -- TTL
        SETTINGS index_granularity = 8192;    -- Index granularity
    """

    cmd, new_env = cmd_env_from_config(config)

    logger.info(f"Running setup for DB '{db_name}' and table '{table_name}'...")
    try:
        process = subprocess.run(
            cmd, input=db_create, env=new_env, capture_output=True, text=True, check=False
        )

        if process.returncode != 0:
            logger.error(f"clickhouse-client error during DB/Table setup for {config['ch_table']} (Code: {process.returncode}):")
            logger.error(f"STDERR: {process.stderr.strip()}")
            if process.stdout.strip():
                logger.error(f"STDOUT: {process.stdout.strip()}")
        else:
            if process.stderr.strip():
                logger.warning(f"clickhouse-client stderr on success for DB/Table setup: {process.stderr.strip()}")
            else:
                logger.debug("DB/Table setup command executed.")

    except FileNotFoundError:
        logger.critical("CRITICAL ERROR: 'clickhouse-client' command not found. Is it installed and in PATH?")
        sys.exit("Fatal: clickhouse-client not found")
    except Exception as e:
        logger.error(f"Error creating database.table {config['ch_table']} : {e}", exc_info=True)
        return


# ------------------------------------------------------------------------------
def init_worker(logfile=None, debug=False):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    get_logger(logfile=logfile, debug=debug)
    logger.debug("init_worker()")


# ------------------------------------------------------------------------------
def convert(src_file: str,
            config,
            loglevel=logging.INFO,
            store_copy_dir: str = None):
    """
    Converts an nfcapd file to CSV using nfdump, then lazily processes the CSV to Parquet
    using Polars (scan_csv + sink_parquet), and finally ingests the Parquet file into ClickHouse.
    Guarantees cleanup of temporary files in `finally` on any exit path.
    """
    start_total = time.time()

    nf_fields = ['ts', 'te', 'td', 'sa', 'da', 'sp', 'dp', 'pr',
                 'fwd', 'stos', 'ipkt', 'ibyt', 'opkt', 'obyt', 'in',
                 'out', 'dtos', 'dir',
                 'nh', 'nhb', 'svln', 'dvln', 'ismc', 'odmc', 'idmc',
                 'osmc', 'mpls1', 'mpls2', 'mpls3', 'mpls4', 'mpls5',
                 'mpls6', 'mpls7', 'mpls8', 'mpls9', 'mpls10', 'cl',
                 'sl', 'al', 'nsa', 'eng', 'exid', 'tr']
    fmt_str = "csv:%ts,%te,%sa,%da,%sp,%dp,%pr,%ipkt,%ibyt,%nsa,%in,%out,%exp"

    parquet_fields_target = ['ts', 'te', 'sa', 'da', 'sp', 'dp', 'pr',
                             'ipkt', 'ibyt', 'nsa', 'in', 'out', 'exid', 'flowsrc']

    csv_fields_if_fmt = ['ts', 'te', 'sa', 'da', 'sp', 'dp', 'pr',
                         'ipkt', 'ibyt', 'nsa', 'in', 'out', 'exp']

    info_return = {'src': src_file}
    drop_columns_candidates = set(nf_fields) - set(parquet_fields_target)
    if 'exp' in csv_fields_if_fmt:
        drop_columns_candidates.discard('exp')
    drop_columns = list(drop_columns_candidates)

    logger_local = logging.getLogger(program_name)

    if not os.path.isfile(src_file):
        raise FileNotFoundError(src_file)

    logger_local.info(f'converting {src_file}')
    nfdump_to_csv_start_time = time.time()

    custom_temp_dir = config.get('temp_dir')
    tmp_prefix = f"{TEMP_FILE_PREFIX}{os.getpid()}_"
    tmp_filename = None
    tmp_parquetfile = None

    try:
        try:
            tmp_file_csv, tmp_filename = tempfile.mkstemp(
                prefix=tmp_prefix, dir=custom_temp_dir, suffix=".csv"
            )
            os.close(tmp_file_csv)
            logger_local.debug(f"Created temporary CSV file: {tmp_filename}")
        except Exception as e:
            logger_local.error(f"Failed to create temporary CSV file in '{custom_temp_dir or 'default temp'}': {e}", exc_info=True)
            return

        new_env = dict(os.environ)
        new_env['TZ'] = 'UTC'

        try:
            with open(tmp_filename, 'w', encoding='utf-8') as f:
                nfdump_cmd = ['nfdump', '-r', src_file, '-q']
                if config['use_fmt']:
                    nfdump_cmd.extend(['-o', fmt_str])
                else:
                    nfdump_cmd.extend(['-o', 'csv'])

                logger_local.debug(f"Running nfdump: {' '.join(nfdump_cmd)}")
                subprocess.run(nfdump_cmd, stdout=f, stderr=subprocess.PIPE, env=new_env, check=True)

        except subprocess.CalledProcessError as e:
            logger_local.error(f"nfdump failed for {src_file} (Return code: {e.returncode})")
            logger_local.error(f"nfdump command: {' '.join(e.cmd)}")
            stderr_content = e.stderr.decode('utf-8', errors='replace').strip() if e.stderr else "No stderr"
            logger_local.error(f"nfdump stderr: {stderr_content}")
            return
        except Exception as e:
            logger_local.error(f'Error running nfdump for {src_file} : {e}', exc_info=True)
            return

        info_return['toCSV'] = time.time() - nfdump_to_csv_start_time
        logger_local.debug(f"{src_file} to CSV in {info_return['toCSV']:.2f}s")

        if store_copy_dir:
            try:
                dest_csv = f"{store_copy_dir}/{os.path.basename(src_file)}.csv"
                logger_local.debug(f"storing copy of temp CSV file in {dest_csv}")
                shutil.copyfile(tmp_filename, dest_csv)
            except Exception as e:
                logger_local.warning(f"Could not copy temp CSV to {store_copy_dir}: {e}")

        try:
            tmp_file_pq, tmp_parquetfile = tempfile.mkstemp(
                prefix=tmp_prefix, dir=custom_temp_dir, suffix=".parquet"
            )
            os.close(tmp_file_pq)
            logger_local.debug(f"Created temporary Parquet file: {tmp_parquetfile}")
        except Exception as e:
            logger_local.error(f"Failed to create temporary Parquet file in '{custom_temp_dir or 'default temp'}': {e}", exc_info=True)
            return

        polars_processing_start_time = time.time()
        current_step_time = time.time()

        try:
            logger_local.debug(f"Polars: Preparing to convert CSV {tmp_filename} to Parquet {tmp_parquetfile}")
            skip_rows = 0
            with open(tmp_filename, 'r', encoding='utf-8') as fp:
                header_line = fp.readline().strip()
                if header_line.startswith('ts,te,td') or header_line.startswith('firstSeen'):
                    skip_rows = 1
                    logger_local.debug(f"Polars: CSV header detected ('{header_line[:30]}...'), skipping first row.")
                else:
                    logger_local.debug(f"Polars: No obvious CSV header detected ('{header_line[:30]}...'), not skipping row.")

            logger_local.debug(f"Polars: Header check took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()

            column_names_for_polars_read = csv_fields_if_fmt if config['use_fmt'] else nf_fields

            csv_schema_overrides = {
                "ts": pl.Utf8, "te": pl.Utf8,
                "sa": pl.Utf8, "da": pl.Utf8, "nsa": pl.Utf8,
                "sp": pl.Utf8, "dp": pl.Utf8, "pr": pl.Utf8,
                "ipkt": pl.Utf8, "ibyt": pl.Utf8,
                "in": pl.Utf8, "out": pl.Utf8,
            }
            if 'exp' in column_names_for_polars_read:
                csv_schema_overrides['exp'] = pl.Utf8
            elif 'exid' in column_names_for_polars_read:
                csv_schema_overrides['exid'] = pl.Utf8

            lf = pl.scan_csv(
                source=tmp_filename,
                has_header=False,
                skip_rows=skip_rows,
                new_columns=column_names_for_polars_read,
                schema_overrides=csv_schema_overrides,
                infer_schema_length=0
            )
            logger_local.debug(f"Polars: CSV scan initiated. Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()

            lazy_schema_names = lf.collect_schema().names()

            if not config['use_fmt']:
                actual_drop_columns = [col for col in drop_columns if col in lazy_schema_names]
                if actual_drop_columns:
                    lf = lf.drop(actual_drop_columns)
                    lazy_schema_names = [c for c in lazy_schema_names if c not in actual_drop_columns]
                    logger_local.debug(f"Polars: Dropped columns (non-fmt): {actual_drop_columns}. Took {time.time() - current_step_time:.4f}s")
                current_step_time = time.time()
            elif 'exp' in lazy_schema_names:
                lf = lf.rename({'exp': 'exid'})
                lazy_schema_names = ['exid' if c == 'exp' else c for c in lazy_schema_names]
                logger_local.debug(f"Polars: Renamed 'exp' to 'exid'. Took {time.time() - current_step_time:.4f}s")
                current_step_time = time.time()

            datetime_format_ms = "%Y-%m-%d %H:%M:%S%.3f"
            datetime_format_no_ms = "%Y-%m-%d %H:%M:%S"

            if "ts" in lazy_schema_names and "te" in lazy_schema_names:
                lf = lf.with_columns([
                    pl.coalesce([
                        pl.col("ts").str.strptime(pl.Datetime, format=datetime_format_ms, strict=False, exact=False),
                        pl.col("ts").str.strptime(pl.Datetime, format=datetime_format_no_ms, strict=False, exact=True)
                    ]).alias("ts"),
                    pl.coalesce([
                        pl.col("te").str.strptime(pl.Datetime, format=datetime_format_ms, strict=False, exact=False),
                        pl.col("te").str.strptime(pl.Datetime, format=datetime_format_no_ms, strict=False, exact=True)
                    ]).alias("te"),
                ])
                logger_local.debug(f"Polars: Datetime conversion defined. Took {time.time() - current_step_time:.4f}s")
                current_step_time = time.time()
            else:
                logger_local.warning("Polars: 'ts' or 'te' column not found in LazyFrame schema, skipping datetime conversion.")

            numeric_col_map = {
                "sp": pl.UInt16, "dp": pl.UInt16, "pr": pl.UInt8,
                "ipkt": pl.UInt64, "ibyt": pl.UInt64,
                "in": pl.UInt16, "out": pl.UInt16, "exid": pl.UInt16
            }

            cast_expressions = []
            for col_name, target_type in numeric_col_map.items():
                if col_name in lazy_schema_names:
                    expr = (
                        pl.col(col_name)
                        .cast(pl.Float64, strict=False)
                        .fill_null(0)
                        .cast(target_type, strict=True)
                    )
                    cast_expressions.append(expr.alias(col_name))

            if cast_expressions:
                lf = lf.with_columns(cast_expressions)
                logger_local.debug(f"Polars: Numeric column casts defined. Took {time.time() - current_step_time:.4f}s")
                current_step_time = time.time()

            if 'flowsrc' not in lazy_schema_names:
                lf = lf.with_columns(pl.lit(config['flowsrc']).cast(pl.UInt16, strict=True).alias('flowsrc'))
                lazy_schema_names.append('flowsrc')
                logger_local.debug(f"Polars: 'flowsrc' column addition defined. Took {time.time() - current_step_time:.4f}s")
                current_step_time = time.time()

            final_columns_present_in_lf = [col for col in parquet_fields_target if col in lazy_schema_names]
            lf = lf.select(final_columns_present_in_lf)
            logger_local.debug(f"Polars: Final column selection defined ({final_columns_present_in_lf}). Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()

            logger_local.debug(f"Polars: Executing LazyFrame plan -> {tmp_parquetfile} via sink_parquet.")
            lf.sink_parquet(tmp_parquetfile, compression='snappy', statistics=True, row_group_size=100_000)
            logger_local.debug(f"Polars: Parquet write via sink_parquet complete. Took {time.time() - current_step_time:.4f}s")

        except PolarsError as e:
            logger_local.error(f"Polars error during CSV to Parquet conversion for {src_file} (CSV: {tmp_filename}): {e}", exc_info=True)
            return
        except Exception as e:
            logger_local.error(f"Unexpected error during CSV to Parquet conversion with Polars for {src_file}: {e}", exc_info=True)
            return

        info_return['toParquet'] = time.time() - polars_processing_start_time
        logger_local.debug(f"{src_file} CSV to Parquet (Polars scan/sink) in {info_return['toParquet']:.2f}s")

        if store_copy_dir:
            try:
                dest_parquet = f"{store_copy_dir}/{os.path.basename(src_file)}.parquet"
                logger_local.debug(f"storing copy of temp Parquet file in {dest_parquet}")
                shutil.copyfile(tmp_parquetfile, dest_parquet)
            except Exception as e:
                logger_local.warning(f"Could not copy temp Parquet to {store_copy_dir}: {e}")

        # Удаляем временный CSV сразу до вставки в ClickHouse, чтобы освободить место в tmpfs
        logger_local.debug(f"{src_file} Removing temporary CSV file: {tmp_filename}")
        if tmp_filename and os.path.exists(tmp_filename):
            try:
                os.remove(tmp_filename)
                tmp_filename = None
            except OSError as e:
                logger_local.warning(f"Could not remove temporary CSV file {tmp_filename}: {e}")

        ch_ingest_start_time = time.time()
        try:
            with open(tmp_parquetfile, 'rb') as f:
                cmd, new_env = cmd_env_from_config(config)
                cmd.append("--query")
                cmd.append(f"INSERT INTO {config['ch_table']} FORMAT Parquet")
                process = subprocess.run(cmd, env=new_env, stdin=f, capture_output=True, text=False, check=False)
                stderr_output = process.stderr.decode('utf-8', errors='replace').strip() if process.stderr else ""
                stdout_output = process.stdout.decode('utf-8', errors='replace').strip() if process.stdout else ""

                if process.returncode != 0:
                    logger_local.error(f"clickhouse-client error during INSERT for {src_file} (Code: {process.returncode}):")
                    if stderr_output:
                        logger_local.error(f"STDERR: {stderr_output}")
                    if stdout_output:
                        logger_local.error(f"STDOUT: {stdout_output}")
                    return
                elif stderr_output:
                    logger_local.warning(f"clickhouse-client stderr on successful INSERT for {src_file}: {stderr_output}")

        except FileNotFoundError:
            logger_local.error(f"Temporary parquet file {tmp_parquetfile} not found for import.")
            tmp_parquetfile = None
            return
        except Exception as e:
            logger_local.error(f'Error inserting into clickhouse: {e}', exc_info=True)
            return

        info_return['toCH'] = time.time() - ch_ingest_start_time
        logger_local.debug(f"Parquet ingest in CH in {info_return['toCH']:.2f}s")

        info_return['total_duration'] = time.time() - start_total
        return info_return

    finally:
        for path_var in (tmp_filename, tmp_parquetfile):
            if path_var and os.path.exists(path_var):
                try:
                    os.remove(path_var)
                    logger_local.debug(f"Removed temporary file: {path_var}")
                except OSError as e:
                    logger_local.warning(f"Could not remove temporary file {path_var}: {e}")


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

    logfile = None
    parser = parser_add_arguments()
    args = parser.parse_args()

    if not args.c:
        if not args.b and not args.imports:
            sys.stderr.write("Error: No basedir or imports provided. Provide either a basedir, imports or a configuration file\n")
            parser.print_help(sys.stderr)
            sys.exit(1)

    watches = list()
    workers = int(args.j)

    if args.l:
        logfile = args.l

    flowsrc_default_cli = args.f if args.f else '0'
    db_tbl_default_cli = args.d if args.d else 'test.testflows'

    if not args.c:
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (CLI mode) ---")

    if args.b and not os.path.isdir(args.b):
        if 'logger' in globals() and logger and logger.hasHandlers():
            logger.error(f"Directory to watch ({args.b}) not found or not a directory")
        else:
            print(f"ERROR: Directory to watch ({args.b}) not found or not a directory")
        sys.exit(2)

    if args.b:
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
            'use_fmt': args.n,
            'temp_dir': None,
            'workers': workers,
            'stability_delay_seconds': 5,
            'stability_max_checks': 10,
            'stability_check_interval_seconds': 1.0
        })

    if args.c and os.path.isfile(args.c):
        config_parser = configparser.ConfigParser()
        config_parser.read(args.c)

        logfile_cfg_default = config_parser.get('DEFAULT', 'logfile', fallback=logfile)
        if logfile_cfg_default != logfile:
            logfile = logfile_cfg_default

        needs_logger_reinit = 'logger' not in globals() or not logger or not logger.hasHandlers()
        if not needs_logger_reinit and logfile:
            current_log_path = None
            for handler in logger.handlers:
                if isinstance(handler, logging.handlers.RotatingFileHandler):
                    current_log_path = handler.baseFilename
                    break
            if current_log_path != logfile:
                needs_logger_reinit = True

        if needs_logger_reinit:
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
                watch_config['temp_dir'] = config_parser.get(section, 'temp_dir', fallback=None)

                if 'watchdir' not in watch_config or not os.path.isdir(watch_config['watchdir']):
                    logger.warning(f"Config Warning: 'watchdir' missing or invalid in section [{section}] of {args.c}. Skipping watch.")
                    continue
                if 'ch_table' not in watch_config:
                    logger.warning(f"Config Warning: 'ch_table' missing in section [{section}] of {args.c}. Skipping watch.")
                    continue

                temp_dir_path = watch_config['temp_dir']
                if temp_dir_path:
                    if not os.path.isdir(temp_dir_path):
                        logger.warning(f"Config Warning: Configured temp_dir '{temp_dir_path}' in section [{section}] is not a valid directory. Using system default.")
                        watch_config['temp_dir'] = None
                    elif not os.access(temp_dir_path, os.W_OK):
                        logger.warning(f"Config Warning: Configured temp_dir '{temp_dir_path}' in section [{section}] is not writable. Using system default.")
                        watch_config['temp_dir'] = None
                    else:
                        logger.info(f"Using custom temporary directory for section [{section}]: {temp_dir_path}")

                watch_config['ch_host'] = config_parser.get(section, 'ch_host', fallback=None)
                watch_config['ch_user'] = config_parser.get(section, 'ch_user', fallback=None)
                watch_config['ch_password'] = config_parser.get(section, 'ch_password', fallback=None)
                watch_config['ch_ttl'] = config_parser.getint(section, 'ch_ttl', fallback=365)
                watch_config['workers'] = config_parser.getint(section, 'workers', fallback=workers)

                use_fmt_default = args.n
                watch_config['use_fmt'] = config_parser.getboolean(section, 'use_fmt', fallback=use_fmt_default)
                watch_config['ch_secure'] = config_parser.getboolean(section, 'ch_secure', fallback=False)
                watch_config['ch_verify'] = config_parser.getboolean(section, 'ch_verify', fallback=True)

                watches.append(watch_config)

            except (KeyError, configparser.NoOptionError) as e:
                logger.warning(f"Config Warning: Missing or invalid key/option '{e}' in section [{section}] of {args.c}")
            except ValueError as e:
                logger.warning(f"Config Warning: Invalid value in section [{section}] of {args.c}: {e}")

        if watches:
            workers_from_config = [w.get('workers') for w in watches if w.get('workers') is not None]
            if workers_from_config:
                workers = workers_from_config[0]
        if workers <= 0:
            workers = 1

    if 'logger' not in globals() or not logger or not logger.hasHandlers():
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (Fallback logger init) ---")

    if len(watches) == 0 and not args.imports:
        logger.error("No directories to watch or files to import, exiting.")
        sys.exit(1)

    mp_ctx = multiprocessing.get_context('spawn')

    if args.imports:
        flowsrc_for_import = args.f if args.f else '0'
        try:
            int(flowsrc_for_import)
        except ValueError:
            logger.error(f"Flowsrc ('-f' or default) for import mode must be an integer string (e.g., '0', '123'). Got: '{flowsrc_for_import}'")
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
            'use_fmt': args.n,
            'temp_dir': None,
            'stability_delay_seconds': 5,
            'stability_max_checks': 10,
            'stability_check_interval_seconds': 1.0
        }
        create_db_and_table(config_for_import)

        import_temp_dirs = [config_for_import.get('temp_dir') or tempfile.gettempdir()]
        cleanup_stale_temp_files(import_temp_dirs)

        all_files_paths = [f for f in args.imports if f.is_file()]
        import_files_str_list = [str(f) for f in all_files_paths if re.fullmatch(r'nfcapd\.\d{12}', f.name)]

        skipped_files_count = len(all_files_paths) - len(import_files_str_list)
        if skipped_files_count > 0:
            logger.warning(f"Skipped {skipped_files_count} files that did not match the 'nfcapd.YYYYMMDDHHMM' pattern or were not files.")

        logger.info(pprint.pformat(import_files_str_list))
        logger.info(f"{len(import_files_str_list)} files to import")
        total_to_process = len(import_files_str_list)
        processed_count = 0
        failed_count = 0

        if total_to_process == 0:
            logger.warning("No valid nfcapd files found in the import list.")
            sys.exit(0)

        status_tracker = StatusTracker(workers=workers, enabled=args.status)

        logger.info(f"Initializing worker pool with {workers} workers (spawn, maxtasksperchild=10) for import mode")
        pool = mp_ctx.Pool(
            workers,
            initializer=init_worker,
            initargs=(logfile, args.debug),
            maxtasksperchild=1
        )

        results_list_async = []

        def submit_next_import():
            if not sig_received and import_files_str_list:
                imp = import_files_str_list.pop(0)
                status_tracker.on_submitted(imp)
                status_tracker.set_extra_queue(len(import_files_str_list))
                res = pool.apply_async(
                    convert, args=(imp, config_for_import, logger.level),
                    callback=lambda r, f_cap=imp: import_completed_callback(r, f_cap),
                    error_callback=lambda e, f_cap=imp: import_error_callback(e, f_cap)
                )
                results_list_async.append(res)
            else:
                status_tracker.set_extra_queue(len(import_files_str_list))

        def import_completed_callback(result, original_file):
            nonlocal processed_count, total_to_process, failed_count
            dur = result.get('total_duration', 0) if result else None
            if result:
                src = result.get('src', original_file)
                logger.info(f"Completed import: {src} in {dur:.2f}s")
            else:
                logger.warning(f"Import worker completed for {original_file} but returned None.")

            status_tracker.on_completed(original_file, duration=dur, ok=bool(result))
            processed_count += 1
            logger.info(f"{len(import_files_str_list)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            submit_next_import()
            if not import_files_str_list and processed_count == total_to_process:
                logger.info("All import tasks submitted and completed/failed.")

        def import_error_callback(error, original_file):
            nonlocal processed_count, failed_count, total_to_process
            logger.error(f"Error from worker pool during import of {original_file}: {str(error)}", exc_info=True)
            status_tracker.on_completed(original_file, ok=False)
            failed_count += 1
            processed_count += 1
            logger.info(f"{len(import_files_str_list)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            submit_next_import()
            if not import_files_str_list and processed_count == total_to_process:
                logger.info("All import tasks submitted and completed/failed (error path).")

        init_sub_nr = min(workers, len(import_files_str_list))
        logger.info(f"Submitting initial {init_sub_nr} import tasks...")
        for _ in range(init_sub_nr):
            submit_next_import()

        sd_notify("READY=1")
        status_tracker.update(force=True)

        try:
            while processed_count < total_to_process and not sig_received:
                time.sleep(1)
                if status_tracker.enabled and status_tracker.has_active_work():
                    status_tracker.update()
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt during import wait loop.")
            sig_received = True
        finally:
            logger.info("Import loop finished or interrupted. Closing pool.")
            sd_notify("STOPPING=1\nSTATUS=Stopping...")
            if pool:
                pool.close()
                pool.join()
            cleanup_stale_temp_files(import_temp_dirs)
            logger.info(f"Import finished. Total attempted: {processed_count}, Succeeded: {processed_count - failed_count}, Failed: {failed_count}")

    else:
        watch_temp_dirs = [w.get('temp_dir') or tempfile.gettempdir() for w in watches]
        cleanup_stale_temp_files(watch_temp_dirs)

        status_tracker = StatusTracker(workers=workers, enabled=args.status, watch_count=len(watches))

        logger.info(f"Initializing worker pool with {workers} workers (spawn, maxtasksperchild=10) for watch mode")
        pool = mp_ctx.Pool(
            workers,
            initializer=init_worker,
            initargs=(logfile, args.debug),
            maxtasksperchild=10
        )
        observer = Observer()
        handlers_list = []

        for watch_idx, watch_conf_item in enumerate(watches):
            logger.info(f"Setting up watch #{watch_idx + 1} for directory: {watch_conf_item['watchdir']}")
            create_db_and_table(watch_conf_item)

            watch_conf_item.setdefault('stability_delay_seconds', 5)
            watch_conf_item.setdefault('stability_max_checks', 10)
            watch_conf_item.setdefault('stability_check_interval_seconds', 1.0)

            event_handler = Handler(pool, watch_conf_item, status_tracker=status_tracker)
            handlers_list.append(event_handler)
            observer.schedule(event_handler, watch_conf_item['watchdir'], recursive=True)
            logger.info(
                f"Watching {watch_conf_item['watchdir']} "
                f"(flowsrc='{watch_conf_item['flowsrc']}') for table '{watch_conf_item['ch_table']}'"
            )

        observer.start()
        sd_notify("READY=1")
        status_tracker.update(force=True)

        last_temp_cleanup = time.time()
        try:
            while not sig_received:
                time.sleep(1)
                if status_tracker.enabled and status_tracker.has_active_work():
                    status_tracker.update()
                if time.time() - last_temp_cleanup >= 60:
                    cleanup_stale_temp_files(watch_temp_dirs)
                    last_temp_cleanup = time.time()
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt during observer loop.")
            sig_received = True
        finally:
            logger.info("Stopping observer and closing pool (watch mode)...")
            sd_notify("STOPPING=1\nSTATUS=Stopping...")
            for h in handlers_list:
                h.stop()
            observer.stop()
            observer.join()
            if pool:
                pool.close()
                pool.join()
            cleanup_stale_temp_files(watch_temp_dirs)
            logger.info("Observer stopped, pool closed. Exiting.")


###############################################################################
if __name__ == '__main__':
    main()
