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
import tempfile
import subprocess

import polars as pl 
from polars.exceptions import PolarsError # Corrected import

from watchdog.observers import Observer
from watchdog.events import RegexMatchingEventHandler
from watchdog.events import FileModifiedEvent
from multiprocessing.pool import Pool

#import clickhouse_driver

from pathlib import Path
import re

program_name = os.path.basename(__file__)
VERSION = "0.2.9" 
logger = logging.getLogger(program_name)

sig_received = False

# IP_PROTO_STR list removed as requested


###############################################################################
# class Handler(PatternMatchingEventHandler):
class Handler(RegexMatchingEventHandler):

    # def __init__(self, pool, ch_table='nfsen.flows', flowsrc='', use_fmt=False): # Original signature
    # --- Added stability check parameters ---
    def __init__(self, pool, config):
        super().__init__(regexes=[r'.*/nfcapd.\d{12}$'],
                         ignore_directories=True)
        self.config = config
        self.pool = pool
        # self.use_fmt = use_fmt

        # --- Added for stability check ---
        # Get stability parameters from config, providing defaults
        # Use .get() for safe access in case keys are missing from a specific config section
        self.stability_delay = int(config.get('stability_delay_seconds', 5))
        self.stability_checks = int(config.get('stability_max_checks', 10))
        self.check_interval = float(config.get('stability_check_interval_seconds', 1.0))

        # Set to keep track of files currently being processed or checked for stability
        self.processing_files = set()

    # Modified callback to accept original_source_file
    def completed_callback(self, result, original_source_file):
        # --- Added check for None result ---
        if result:
            # Use .get with a fallback for total_duration if it's not in the result dict for some reason
            total_duration = result.get('total_duration', result.get('toCSV', 0) + result.get('toParquet', 0) + result.get('toCH', 0))
            logger.info(f"Completed: {result['src']} in {total_duration:.2f} seconds")
            logger.info(f"\t to CSV: {result['toCSV']:.2f}s, to Parquet: {result['toParquet']:.2f}s, CH ingest: {result['toCH']:.2f}s")
        else:
            # Log if the callback receives None, indicating potential early failure in 'convert'
            logger.warning(f"Completed callback received None result for {original_source_file}.")

        # Remove from processing set
        if original_source_file in self.processing_files:
            self.processing_files.remove(original_source_file)
            logger.debug(f"Removed {original_source_file} from processing_files set after completion.")
        else:
            # This case might happen if the file was removed due to an error during stability check
            # or if the event was somehow duplicated after processing started and finished quickly.
            logger.debug(f"File {original_source_file} was not in processing_files set upon completion. This might be okay if it was handled earlier.")


    # Modified callback to accept original_source_file
    def error_callback(self, error, original_source_file):
        logger.error(f"Error from worker pool for {original_source_file}: {error}", exc_info=True) # Log traceback if possible

        # Remove from processing set
        if original_source_file in self.processing_files:
            self.processing_files.remove(original_source_file)
            logger.debug(f"Removed {original_source_file} from processing_files set after error.")
        else:
            # Similar to completed_callback, this might be okay under certain race conditions or prior removals.
            logger.debug(f"File {original_source_file} was not in processing_files set upon error. This might be okay if it was handled earlier.")


    # --- NEW: Method to check file stability ---
    def _check_stability_and_submit(self, source_file):
        """
        Checks if the file modification time is stable for a configured duration
        before submitting it to the processing pool.
        Manages removal from self.processing_files if submission does not occur.
        Callbacks (completed_callback, error_callback) handle removal if submitted.
        """
        logger.debug(f"Checking stability for {source_file}...")
        last_mtime = -1
        stable_since = -1
        checks_done = 0
        submitted_to_pool = False # Flag to track if the file was successfully submitted

        try:
            while checks_done < self.stability_checks:
                checks_done += 1
                try:
                    if not os.path.exists(source_file):
                        logger.warning(f"File {source_file} disappeared during stability check. Skipping.")
                        return # Exit method; finally block will handle removal from processing_files

                    current_mtime = os.path.getmtime(source_file)
                    now = time.time()

                    if last_mtime == -1: # First check
                        last_mtime = current_mtime
                        stable_since = now
                        logger.debug(f"[{checks_done}/{self.stability_checks}] Initial mtime for {os.path.basename(source_file)}: {last_mtime}")
                    elif current_mtime != last_mtime: # File modified since last check
                        logger.debug(f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} modified again (mtime: {current_mtime}). Resetting stability timer.")
                        last_mtime = current_mtime
                        stable_since = now
                    else: # File mtime is stable
                        stable_duration = now - stable_since
                        logger.debug(f"[{checks_done}/{self.stability_checks}] File {os.path.basename(source_file)} mtime stable ({current_mtime}) for {stable_duration:.2f}s.")
                        if stable_duration >= self.stability_delay:
                            logger.info(f"File {os.path.basename(source_file)} is stable for {stable_duration:.2f}s (>= {self.stability_delay}s). Submitting.")
                            # Submit using the config passed to this handler instance
                            # Use lambda to capture current source_file for callbacks
                            self.pool.apply_async(convert,
                                                  args=(source_file, self.config),
                                                  callback=lambda res, sf_captured=source_file: self.completed_callback(res, sf_captured),
                                                  error_callback=lambda err, sf_captured=source_file: self.error_callback(err, sf_captured))
                            submitted_to_pool = True # Mark as submitted
                            return # Submitted successfully; callbacks will handle removal from processing_files

                except FileNotFoundError:
                     logger.warning(f"File {source_file} not found during stability check (race condition?). Skipping.")
                     return # Exit method; finally block will handle removal from processing_files
                except Exception as e:
                    logger.error(f"Error checking stability for {source_file}: {e}", exc_info=True)
                    # Allow loop to continue for more checks if desired, or return to stop trying for this file
                    # For now, we let it try more checks, but if it fails consistently, it will eventually timeout.
                    # If a single error should stop all checks for this file, 'return' here.
                    pass

                # Wait before the next check, unless it was the last check
                if checks_done < self.stability_checks:
                    time.sleep(self.check_interval)

            # If loop finished without submitting (e.g. not stabilized)
            logger.warning(f"File {os.path.basename(source_file)} did not stabilize within {self.stability_checks} checks ({self.stability_checks * self.check_interval:.1f}s max wait). Skipping submission.")
            # 'submitted_to_pool' remains False, finally block will handle removal.

        finally:
            # This block executes if the try block is exited via return, an exception, or normal completion.
            # If the file was not submitted to the pool for any reason, remove it from processing_files.
            # If it was submitted, submitted_to_pool is True, and callbacks are responsible.
            if not submitted_to_pool:
                if source_file in self.processing_files:
                    self.processing_files.remove(source_file)
                    logger.debug(f"Removed {source_file} from processing_files set (was not submitted to pool or failed pre-submission).")


    # --- MODIFIED: Use stability check and processing_files set ---
    def on_moved(self, event):
        logger.debug(f'Received moved event - {event.dest_path}')
        dest_path = event.dest_path
        # Check if the destination path matches the final nfcapd pattern
        # Use the original regex from __init__
        if self.regexes and re.match(self.regexes[0], dest_path):
            if dest_path in self.processing_files:
                logger.debug(f"File {dest_path} is already being processed or checked (move event). Ignoring.")
                return # Already handling this file
            self.processing_files.add(dest_path)
            logger.debug(f"Added {dest_path} to processing_files set (move event). Starting stability check.")
            self._check_stability_and_submit(dest_path)
        else:
            logger.debug(f"Ignoring moved event for non-matching file name: {dest_path}")

    # --- MODIFIED: Use stability check and processing_files set ---
    def on_created(self, event):
        logger.debug(f'Received created event - {event.src_path}')
        src_path = event.src_path
        # Check if the created path matches the final nfcapd pattern
        if self.regexes and re.match(self.regexes[0], src_path):
            if src_path in self.processing_files:
                logger.debug(f"File {src_path} is already being processed or checked (create event). Ignoring.")
                return # Already handling this file
            self.processing_files.add(src_path)
            logger.debug(f"Added {src_path} to processing_files set (create event). Starting stability check.")
            self._check_stability_and_submit(src_path)
        else:
            logger.debug(f"Ignoring created event for non-matching file name: {src_path}")


    # For some reasons the watcher fails after a length of time with
    # TypeError: expected str, bytes or os.PathLike object, not NoneType
    # In Handler.dispatch(event) (watchdog/events.py:476 in dispatch)
    # Which is this line:
    #  paths.append(os.fsdecode(event.dest_path))
    # Overriding the dispatch method to catch this exception and logging it...
    # So that at least the exception doesn't stop the watchdog
    def dispatch(self, event):
        try:
            if not isinstance(event, FileModifiedEvent):
                logger.debug(event)
            super().dispatch(event)
        except TypeError as te:
            logger.error('TypeError on dispatch event')
            logger.error(te)
            logger.error(event)
        # --- Added generic exception catch ---
        except Exception as e:
             logger.error(f'Unexpected error during event dispatch: {e}', exc_info=True)
             logger.error(f'Event Object causing error: {event}')


###############################################################################
class ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        print('\n\033[1;33mError: {}\x1b[0m\n'.format(message))
        self.print_help(sys.stderr)
        # self.exit(2, '%s: error: %s\n' % (self.prog, message))
        self.exit(2)


###############################################################################
class CustomConsoleFormatter(logging.Formatter):
    """
        Log facility format
    """
    def format(self, record):
        # info = '\033[0;32m'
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
            # formatter = '%(asctime)s %(levelname)s [%(filename)s.py:%(lineno)s/%(funcName)s] %(message)s'
            formatter = '%(levelname)s [%(filename)s:%(lineno)s/%(funcName)s] %(message)s'
            log_fmt = debug + formatter + reset
            self._style._fmt = log_fmt
        else:
            self._style._fmt = formatter

        return super().format(record)


###############################################################################
# Subroutines
def get_logger(logfile=None, debug=False):
    logger = logging.getLogger(program_name)

    # Prevent adding handlers multiple times if called again
    if logger.hasHandlers():
        logger.handlers.clear()

    # Create handlers
    console_handler = logging.StreamHandler()
    console_formatter = CustomConsoleFormatter()
    console_handler.setFormatter(console_formatter)

    if logfile:
        try:
             # Ensure log directory exists
             log_dir = os.path.dirname(logfile)
             if log_dir and not os.path.exists(log_dir):
                 os.makedirs(log_dir, exist_ok=True)
                 print(f"Created log directory: {log_dir}")

             file_handler = logging.handlers.RotatingFileHandler(filename=logfile, backupCount=2, maxBytes=10**7)
             file_formatter = logging.Formatter('%(asctime)s  %(levelname)-5s %(filename)-10s %(lineno)d %(funcName)-20s %(message)s')
             file_handler.setFormatter(file_formatter)
             logger.addHandler(file_handler)
        except Exception as e:
             print(f"Error setting up file logger '{logfile}': {e}. Logging to console only.")
             # Fallback to console if file logging fails
             pass # Console handler will be added below anyway

    # Always add console handler (might be the only one if logfile failed/wasn't specified)
    logger.addHandler(console_handler)

    # Set level after handlers are added
    logger.setLevel(logging.DEBUG if debug else logging.INFO)
    # Set console handler level based on debug flag if file logger is active
    if logfile and not debug:
        console_handler.setLevel(logging.WARNING)

    logger.propagate = False
    return logger


# Subroutines
# ------------------------------------------------------------------------------
def parser_add_arguments():
    """
        Parse command line parameters
    """
    parser = ArgumentParser(
        prog=program_name,
        description=textwrap.dedent('''\
                        Watches a directory (and its subdirectories) for new nfcapd files appearing,
                         converts them to parquet and inserts into clickhouse.

                        Only files named 'nfcapd.YYYYMMDDHHMM' are picked up, thereby effectively ignoring files currently being generated by the nfdump tools.
                        '''),
        formatter_class=argparse.RawTextHelpFormatter, )

    parser.add_argument("-b",
                        metavar="basedir",
                        help=textwrap.dedent('''\
                        Base directory to watch for nfdump files
                        '''),
                        action="store",
                        )

    parser.add_argument("-d",
                        metavar="database.table",
                        help=textwrap.dedent('''\
                        Database and table to use, specified as <db>.<table>.
                        Default is test.testflows if not specified
                        '''),
                        action="store",
                        )

    parser.add_argument("--host",
                        metavar="host",
                        help=textwrap.dedent('''\
                        Clickhouse hostname.
                        Default is localhost
                        '''),
                        action="store",
                        )

    parser.add_argument("-u", "--user",
                        metavar="user",
                        help=textwrap.dedent('''\
                        Username for clickhouse-client to use for authenticating to clickhouse.
                        Default is not to use any username (equal to the 'default' user)
                        '''),
                        action="store",
                        )

    parser.add_argument("-p", "--password",
                        metavar="password",
                        help=textwrap.dedent('''\
                        Password for clickhouse-client to use for authenticating to clickhouse.
                        Default is not to use any password (the default user is passwordless)
                        '''),
                        action="store",
                        )

    parser.add_argument("-j",
                        metavar="# of workers",
                        help=textwrap.dedent('''\
                        Number of workers (processes) to start for conversion.
                        Defaults to 1 if not specified.
                        '''),
                        action="store",
                        default=1,
                        )

    parser.add_argument("-f",
                        metavar='flowsrc',
                        help=textwrap.dedent('''\
                        Additional flowsrc name stored in the flowsrc column
                        '''),
                        action="store",
                        default=''
                        )

    parser.add_argument("-c",
                        metavar='config file',
                        help=textwrap.dedent('''\
                        load config from this file.
                        If a config file is specified then all
                        other command line options are ignored
                        '''),
                        action="store",
                        default=''
                        )

    parser.add_argument("-l",
                        metavar='log file',
                        help=textwrap.dedent('''\
                        Log to the specified file instead
                        of logging to console.
                        '''),
                        action="store",
                        )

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

    parser.add_argument("-V", "--version",
                        help="print version and exit",
                        action="version",
                        version='%(prog)s (version {})'.format(VERSION))

    return parser


# ------------------------------------------------------------------------------
def cmd_env_from_config(config):
    cmd = ['clickhouse-client']
    # Use .get() for safer access to config dictionary keys
    if config.get('ch_host'):
        cmd.extend(['--host', config['ch_host']])
    if config.get('ch_secure'):
        cmd.extend(['--secure'])
        if config.get('ch_verify') is False: # Check explicitly for False
            cmd.extend([' --accept-invalid-certificate']) # Original flag spelling

    new_env = dict(os.environ)
    if config.get('ch_user'):
        new_env['CLICKHOUSE_USER'] = config['ch_user']
    if config.get('ch_password'):
        new_env['CLICKHOUSE_PASSWORD'] = config['ch_password']

    return cmd, new_env


# ------------------------------------------------------------------------------
def create_db_and_table(config):
    # Ensure ch_table key exists before splitting
    if 'ch_table' not in config or '.' not in config['ch_table']:
        logger.error(f"Invalid or missing 'ch_table' in configuration: {config.get('ch_table')}. Cannot create table.")
        return # Exit function if table name is invalid

    db_name = config['ch_table'].split('.')[0]
    table_name = config['ch_table'].split('.')[1]
    # Use get() with a default TTL (e.g., 365 days)
    ttl_days = config.get('ch_ttl', 365) # Use 365 as default TTL

    # Use backticks for identifiers
    db_create = f"CREATE DATABASE IF NOT EXISTS `{db_name}`;" # Use backticks for safety
    # --- Removed 'prs' column from CREATE TABLE ---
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
        PARTITION BY toYYYYMMDD(ts)             -- Partition by month
        PRIMARY KEY (ts, te, sa, da, dp)      -- <<< Primary key as requested
        ORDER BY (ts, te, sa, da, dp, sp)     -- <<< Order by as requested
        TTL te + toIntervalDay({ttl_days})    -- TTL
        SETTINGS index_granularity = 8192;    -- Index granularity
    """

    cmd, new_env = cmd_env_from_config(config)
    # Add --query for multi-statement execution
    # cmd.append('--query')

    logger.info(f"Running setup for DB '{db_name}' and table '{table_name}'...")
    try:
        process = subprocess.run(cmd, input=db_create, # Pass string directly because text=True
                                 env=new_env, capture_output=True, text=True, check=False)
        # ------------------------------------------------

        if process.returncode != 0:
            logger.error(f"clickhouse-client error during DB/Table setup for {config['ch_table']} (Code: {process.returncode}):")
            logger.error(f"STDERR: {process.stderr.strip()}")
            if process.stdout.strip(): logger.error(f"STDOUT: {process.stdout.strip()}")
        else:
             if process.stderr.strip(): logger.warning(f"clickhouse-client stderr on success for DB/Table setup: {process.stderr.strip()}")
             else: logger.debug("DB/Table setup command executed.")

    except FileNotFoundError:
         # Kept specific check for client missing
         logger.critical(f"CRITICAL ERROR: 'clickhouse-client' command not found. Is it installed and in PATH?")
         sys.exit("Fatal: clickhouse-client not found")
    except Exception as e:
        logger.error(f"Error creating database.table {config['ch_table']} : {e}", exc_info=True) # Added exc_info
        return


# ------------------------------------------------------------------------------
def init_worker():
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    logger.debug("init_worker()")


# ------------------------------------------------------------------------------
def convert(src_file: str,
            config,
            loglevel=logging.INFO, 
            store_copy_dir: str=None):
    """
    Converts an nfcapd file to CSV using nfdump, then lazily processes the CSV to Parquet
    using Polars (scan_csv + sink_parquet), and finally ingests the Parquet file into ClickHouse.
    For detailed Polars internal debugging, set POLARS_VERBOSE=1 environment variable.
    """
    start_total = time.time()
    polars_processing_start_time = 0 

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
    tmp_filename = None
    tmp_parquetfile = None

    try:
        tmp_file_csv, tmp_filename = tempfile.mkstemp(dir=custom_temp_dir, suffix=".csv")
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
            subprocess.run(nfdump_cmd, stdout=f, env=new_env, check=True)

    except subprocess.CalledProcessError as e:
        logger_local.error(f"nfdump failed for {src_file} (Return code: {e.returncode})")
        logger_local.error(f"nfdump command: {' '.join(e.cmd)}")
        stderr_content = e.stderr.decode('utf-8', errors='replace').strip() if e.stderr else "No stderr"
        logger_local.error(f"nfdump stderr: {stderr_content}")
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return
    except Exception as e:
        logger_local.error(f'Error running nfdump for {src_file} : {e}', exc_info=True)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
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
        tmp_file_pq, tmp_parquetfile = tempfile.mkstemp(dir=custom_temp_dir, suffix=".parquet")
        os.close(tmp_file_pq)
        logger_local.debug(f"Created temporary Parquet file: {tmp_parquetfile}")
    except Exception as e:
        logger_local.error(f"Failed to create temporary Parquet file in '{custom_temp_dir or 'default temp'}': {e}", exc_info=True)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return

    polars_processing_start_time = time.time()
    current_step_time = time.time()

    try:
        logger_local.debug(f"Polars: Preparing to convert CSV {tmp_filename} to Parquet {tmp_parquetfile} using scan_csv and sink_parquet.")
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
            # Read all potentially numeric fields as Utf8 first
            "sp": pl.Utf8, "dp": pl.Utf8, "pr": pl.Utf8,
            "ipkt": pl.Utf8, "ibyt": pl.Utf8,
            "in": pl.Utf8, "out": pl.Utf8,
        }
        # If 'exp' is a distinct column name (from fmt_str), read it as Utf8 too
        if 'exp' in column_names_for_polars_read: 
            csv_schema_overrides['exp'] = pl.Utf8
        # If 'exid' is a column name (from default nf_fields), ensure it's Utf8
        elif 'exid' in column_names_for_polars_read:
            csv_schema_overrides['exid'] = pl.Utf8


        logger_local.debug(f"Polars: Scanning CSV file {tmp_filename} with skip_rows={skip_rows}, columns={column_names_for_polars_read}, schema_overrides={csv_schema_overrides}")
        lf = pl.scan_csv(
            source=tmp_filename,
            has_header=False, 
            skip_rows=skip_rows,
            new_columns=column_names_for_polars_read,
            schema_overrides=csv_schema_overrides, 
            infer_schema_length=0 # Disable inference as we override all important types
        )
        logger_local.debug(f"Polars: CSV scan initiated. Took {time.time() - current_step_time:.4f}s")
        current_step_time = time.time()
        
        lazy_schema_names = lf.collect_schema().names()

        if not config['use_fmt']:
            actual_drop_columns = [col for col in drop_columns if col in lazy_schema_names] 
            if actual_drop_columns:
                lf = lf.drop(actual_drop_columns)
                logger_local.debug(f"Polars: Dropped columns (non-fmt): {actual_drop_columns}. Took {time.time() - current_step_time:.4f}s")
            else:
                logger_local.debug(f"Polars: No columns to drop (non-fmt). Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()
            lazy_schema_names = lf.collect_schema().names() 
        elif 'exp' in lazy_schema_names and 'exp' != 'exid': 
             lf = lf.rename({'exp': 'exid'})
             logger_local.debug(f"Polars: Renamed 'exp' to 'exid'. Took {time.time() - current_step_time:.4f}s")
             current_step_time = time.time()
             lazy_schema_names = lf.collect_schema().names() 
        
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
            logger_local.debug(f"Polars: Datetime conversion for 'ts'/'te' defined. Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()
        else:
            logger_local.warning("Polars: 'ts' or 'te' column not found in LazyFrame schema, skipping datetime conversion.")

        # Define numeric columns and their target types
        numeric_col_map = {
            "sp": pl.UInt16, "dp": pl.UInt16, "pr": pl.UInt8,
            "ipkt": pl.UInt64, "ibyt": pl.UInt64,
            "in": pl.UInt16, "out": pl.UInt16, "exid": pl.UInt16
        }
        
        cast_expressions = []
        for col_name, target_type in numeric_col_map.items():
            if col_name in lazy_schema_names:
                # First, try to cast to Float64 (handles "X.0"), fill errors with 0, then cast to target integer type
                # strict=False for Float64 parse, so non-numeric strings become null
                # fill_null(0) to match default behavior for these fields
                # strict=True for final cast to ensure data integrity if something unexpected passes Float64 conversion
                expr = (
                    pl.col(col_name)
                    .cast(pl.Float64, strict=False) # Try to parse as float, non-parsable become null
                    .fill_null(0)                   # If parse failed (null) or was already null, fill with 0
                    .cast(target_type, strict=True) # Cast to final integer type
                )
                cast_expressions.append(expr.alias(col_name))
        
        if cast_expressions:
            lf = lf.with_columns(cast_expressions)
            logger_local.debug(f"Polars: Numeric column casts (Utf8 -> Float64 -> Int) defined. Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()


        if 'flowsrc' not in lazy_schema_names:
            # Assuming config['flowsrc'] is a string that can be directly cast to UInt16
            # If config['flowsrc'] could also be like "X.0", similar float conversion would be needed
            lf = lf.with_columns(pl.lit(config['flowsrc']).cast(pl.UInt16, strict=True).alias('flowsrc'))
            logger_local.debug(f"Polars: 'flowsrc' column addition defined. Took {time.time() - current_step_time:.4f}s")
            current_step_time = time.time()
            lazy_schema_names = lf.collect_schema().names() 
        
        final_columns_present_in_lf = [col for col in parquet_fields_target if col in lazy_schema_names]
        lf = lf.select(final_columns_present_in_lf)
        logger_local.debug(f"Polars: Final column selection defined ({final_columns_present_in_lf}). Took {time.time() - current_step_time:.4f}s")
        current_step_time = time.time()

        logger_local.debug(f"Polars: Executing LazyFrame plan and writing to Parquet file {tmp_parquetfile} with sink_parquet.")
        lf.sink_parquet(tmp_parquetfile, compression='snappy', statistics=True) 
        logger_local.debug(f"Polars: Parquet write via sink_parquet complete. Took {time.time() - current_step_time:.4f}s")

    except PolarsError as e: # Use the corrected import
        logger_local.error(f"Polars error during CSV to Parquet conversion for {src_file} (CSV: {tmp_filename}): {e}", exc_info=True)
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return 
    except Exception as e: 
        logger_local.error(f"Unexpected error during CSV to Parquet conversion with Polars for {src_file}: {e}", exc_info=True)
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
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

    logger_local.debug(f"{src_file} Removing temporary CSV file: {tmp_filename}")
    if tmp_filename and os.path.exists(tmp_filename):
        try:
            os.remove(tmp_filename)
        except OSError as e:
            logger_local.warning(f"Could not remove temporary CSV file {tmp_filename}: {e}")
            tmp_filename = None

    # Import the parquet file into clickhouse
    ch_ingest_start_time = time.time()
    try:
        with open(tmp_parquetfile, 'rb') as f:
            cmd, new_env = cmd_env_from_config(config)
            cmd.append("--query")
            cmd.append(f"INSERT INTO {config['ch_table']} FORMAT Parquet")
            try:
                process = subprocess.run(cmd, env=new_env, stdin=f, capture_output=True, text=False, check=False)
                stderr_output = process.stderr.decode('utf-8', errors='replace').strip() if process.stderr else ""
                stdout_output = process.stdout.decode('utf-8', errors='replace').strip() if process.stdout else ""

                if process.returncode != 0:
                    logger_local.error(f"clickhouse-client error during INSERT for {src_file} (Code: {process.returncode}):")
                    if stderr_output: logger_local.error(f"STDERR: {stderr_output}")
                    if stdout_output: logger_local.error(f"STDOUT: {stdout_output}")
                    if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
                    return
                elif stderr_output:
                    logger_local.warning(f"clickhouse-client stderr on successful INSERT for {src_file}: {stderr_output}")

            except Exception as e:
                logger_local.error(f"Error during subprocess run for clickhouse-client INSERT: {e}", exc_info=True)
                if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
                return

    except FileNotFoundError:
        logger_local.error(f"Temporary parquet file {tmp_parquetfile} not found for import.")
        tmp_parquetfile = None
        return
    except Exception as e:
        logger_local.error(f'Error inserting into clickhouse: {e}', exc_info=True)
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        return

    info_return['toCH'] = time.time() - ch_ingest_start_time
    logger_local.debug(f"Parquet ingest in CH in {info_return['toCH']:.2f}s")

    logger_local.debug(f"{src_file} Removing temporary Parquet file: {tmp_parquetfile}")
    if tmp_parquetfile and os.path.exists(tmp_parquetfile):
        try:
            os.remove(tmp_parquetfile)
        except OSError as e:
             logger_local.warning(f"Could not remove temporary Parquet file {tmp_parquetfile}: {e}")

    info_return['total_duration'] = time.time() - start_total
    return info_return


###############################################################################
def main():
    global sig_received, logger # logger is module global
    def signal_handler(signum, frame):
        global sig_received
        sig_received = True
        signame = signal.Signals(signum).name
        logger.info(f'Signal {signame} received. Exiting gracefully.')

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    pp = pprint.PrettyPrinter(indent=4)

    logfile = None

    parser = parser_add_arguments()
    args = parser.parse_args()

    if not args.c:
        if not args.b and not args.imports:
            # Logger might not be initialized yet, print to stderr for this specific error
            sys.stderr.write("Error: No basedir or imports provided. Provide either a basedir, imports or a configuration file\n")
            parser.print_help(sys.stderr)
            exit(1)


    watches = list()
    workers = int(args.j) # Default 1

    if args.l:
        logfile = args.l

    flowsrc_default_cli = '0' 
    if args.f:
        flowsrc_default_cli = args.f # This will be used for --import or if no config file

    db_tbl_default_cli ='test.testflows'
    if args.d:
        db_tbl_default_cli = args.d


    # Initialize logger early if not using config, or for config file path issues
    if not args.c:
        logger = get_logger(logfile=logfile, debug=args.debug) # logger becomes global here
        logger.info(f"--- {program_name} v{VERSION} Starting (CLI mode) ---")


    if args.b and not os.path.isdir(args.b):
        # Use logger if initialized, otherwise print
        if 'logger' in globals() and logger and logger.hasHandlers(): # Check if logger is initialized
            logger.error(f"Directory to watch ({args.b}) not found or not a directory")
        else: # Fallback if logger isn't ready (e.g. -l fails before this)
            print(f"ERROR: Directory to watch ({args.b}) not found or not a directory")
        exit(2)

    if args.b: # This implies not using -c for this specific watch setup
        watches.append({'watchdir': args.b,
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
        config_parser = configparser.ConfigParser() # Renamed to avoid conflict with 'config' dict in convert
        config_parser.read(args.c)
        
        logfile_cfg_default = config_parser.get('DEFAULT', 'logfile', fallback=logfile)
        if logfile_cfg_default != logfile : # If changed by config default
            logfile = logfile_cfg_default
        
        # Initialize/Re-initialize logger here (after config read, before potential error exits during config parse)
        # Ensures logger uses config settings if available.
        # Check if logger needs reinitialization (e.g., logfile changed or not yet initialized)
        needs_logger_reinit = 'logger' not in globals() or not logger or not logger.hasHandlers()
        if not needs_logger_reinit and logfile: # if logger exists, check if file handler path matches new logfile
            current_log_path = None
            for handler_idx in range(len(logger.handlers)): # Iterate by index to avoid issues with handler removal/clearing if any
                handler = logger.handlers[handler_idx]
                if isinstance(handler, logging.handlers.RotatingFileHandler):
                    current_log_path = handler.baseFilename
                    break
            if current_log_path != logfile:
                needs_logger_reinit = True
        
        if needs_logger_reinit:
             logger = get_logger(logfile=logfile, debug=args.debug)


        logger.info(f"--- {program_name} v{VERSION} Starting (Config mode: {args.c}) ---")

        watches = [] # Reset watches, config file takes precedence
        for section in config_parser.sections():
            if section == 'DEFAULT': continue 
            try:
                watch_config = dict(config_parser[section])
                watch_config['flowsrc'] = section # Section name IS the flowsrc identifier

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
                watch_config['workers'] = config_parser.getint(section, 'workers', fallback=workers) # Fallback to global workers if not in section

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
             if workers_from_config: # If any section specifies workers
                 workers = workers_from_config[0] # Use the first one found
        if workers <= 0: workers = 1


    # Final logger check if it wasn't initialized by CLI or config logic paths
    if 'logger' not in globals() or not logger or not logger.hasHandlers():
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (Fallback logger init) ---")


    if len(watches) == 0 and not args.imports:
        logger.error("No directories to watch or files to import, exiting.")
        exit(1)

    if args.imports:
        flowsrc_for_import = args.f if args.f else '0'
        try:
            int(flowsrc_for_import) 
        except ValueError:
            logger.error(f"Flowsrc ('-f' or default) for import mode must be a string representing an integer (e.g., '0', '123'). Got: '{flowsrc_for_import}'")
            exit(1)
        
        logger.info(f"Specified files to import into '{db_tbl_default_cli}' with flowsrc='{flowsrc_for_import}':")
        
        config_for_import = {'ch_host': args.host,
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

        all_files_paths = [f for f in args.imports if f.is_file()] 
        import_files_str_list = [str(f) for f in all_files_paths if re.fullmatch(r'.*/nfcapd.\d{12}', str(f))] # Renamed to avoid clash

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
            exit(0)
            
        logger.info(f"Initializing worker pool with {workers} workers for import mode")
        pool = Pool(workers, init_worker)


        results_list_async = [] # Renamed to avoid clash

        def import_completed_callback(result):
            nonlocal processed_count, total_to_process, failed_count, import_files_str_list, pool, config_for_import, results_list_async
            if result:
                 src = result.get('src','?')
                 dur = result.get('total_duration', 0)
                 logger.info(f"Completed import: {src} in {dur:.2f}s")
            else:
                 logger.warning("Import worker completed but returned None (potential early failure).")

            processed_count += 1
            logger.info(f"{len(import_files_str_list)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            if not sig_received and import_files_str_list:
                imp = import_files_str_list.pop(0) 
                res = pool.apply_async(convert, args=(imp, config_for_import, logger.level), # logger.level is global logger's level
                                       callback=import_completed_callback,
                                       error_callback=import_error_callback)
                results_list_async.append(res) 
            elif not import_files_str_list and processed_count == total_to_process:
                logger.info("All import tasks submitted and completed/failed.")


        def import_error_callback(error):
            nonlocal processed_count, failed_count, total_to_process, import_files_str_list, pool, config_for_import, results_list_async
            # The error is the exception object itself. We can log its str representation.
            # For the original file, it's not directly available here if `convert` fails before returning src.
            logger.error(f"Error from worker pool during import: {str(error)}", exc_info=True) 
            failed_count += 1
            processed_count += 1 
            logger.info(f"{len(import_files_str_list)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            if not sig_received and import_files_str_list:
                imp = import_files_str_list.pop(0)
                res = pool.apply_async(convert, args=(imp, config_for_import, logger.level),
                                       callback=import_completed_callback,
                                       error_callback=import_error_callback)
                results_list_async.append(res) 
            elif not import_files_str_list and processed_count == total_to_process:
                 logger.info("All import tasks submitted and completed/failed (error path).")


        init_sub_nr = min(workers, len(import_files_str_list))
        logger.info(f"Submitting initial {init_sub_nr} import tasks...")
        for _ in range(init_sub_nr):
            if import_files_str_list: 
                f_imp = import_files_str_list.pop(0) 
                res = pool.apply_async(convert, args=(f_imp, config_for_import, logger.level),
                                 callback=import_completed_callback,
                                 error_callback=import_error_callback)
                results_list_async.append(res)

        try:
            while processed_count < total_to_process and not sig_received:
                time.sleep(1) 
        except KeyboardInterrupt: 
            logger.info("KeyboardInterrupt during import wait loop.")
            sig_received = True 
        finally:
            logger.info("Import loop finished or interrupted. Closing pool.")
            if pool: 
                pool.close()
                pool.join()
            logger.info(f"Import finished. Total attempted: {processed_count}, Succeeded: {processed_count - failed_count}, Failed: {failed_count}")

    else: # Watch mode
        logger.info(f"Initializing worker pool with {workers} workers for watch mode")
        pool = Pool(workers, init_worker)
        observer = Observer()
        for watch_idx, watch_conf_item in enumerate(watches): 
            logger.info(f"Setting up watch #{watch_idx + 1} for directory: {watch_conf_item['watchdir']}")
            create_db_and_table(watch_conf_item) 

            watch_conf_item.setdefault('stability_delay_seconds', 5)
            watch_conf_item.setdefault('stability_max_checks', 10)
            watch_conf_item.setdefault('stability_check_interval_seconds', 1.0)

            event_handler = Handler(pool, watch_conf_item) 
            observer.schedule(event_handler, watch_conf_item['watchdir'], recursive=True)
            logger.info(f"Watching {watch_conf_item['watchdir']} (flowsrc='{watch_conf_item['flowsrc']}') for table '{watch_conf_item['ch_table']}'")


        observer.start()
        try:
            while not sig_received:
                time.sleep(1)
        except KeyboardInterrupt: 
            logger.info("KeyboardInterrupt during observer loop.")
            sig_received = True 
        finally:
            logger.info("Stopping observer and closing pool (watch mode)...")
            observer.stop()
            observer.join()
            if pool: 
                pool.close()
                pool.join()
            logger.info("Observer stopped, pool closed. Exiting.")


###############################################################################
if __name__ == '__main__':
    main()