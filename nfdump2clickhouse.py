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

import pyarrow as pa
import pyarrow.csv
import pyarrow.parquet as pq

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

    start_total = time.time() # Capture start time for total duration

    # Max size of chunk to read at a time
    block_size = 2 * 1024 * 1024

    # The default fields (order) present in the nfcapd files
    nf_fields = ['ts', 'te', 'td', 'sa', 'da', 'sp', 'dp', 'pr',
                 'fwd', 'stos', 'ipkt', 'ibyt', 'opkt', 'obyt', 'in',
                 'out', 'dtos', 'dir',
                 'nh', 'nhb', 'svln', 'dvln', 'ismc', 'odmc', 'idmc',
                 'osmc', 'mpls1', 'mpls2', 'mpls3', 'mpls4', 'mpls5',
                 'mpls6', 'mpls7', 'mpls8', 'mpls9', 'mpls10', 'cl',
                 'sl', 'al', 'nsa', 'eng', 'exid', 'tr']
    fmt_str = "csv:%ts,%te,%sa,%da,%sp,%dp,%pr,%ipkt,%ibyt,%nsa,%in,%out,%exp"
    # The default fields that should be carried over to the parquet file
    # exid == exporter id
    parquet_fields = ['ts', 'te', 'sa', 'da', 'sp', 'dp', 'pr',
                      'ipkt', 'ibyt', 'nsa', 'in', 'out', 'exid']

    info_return = {
        'src': src_file,
    }

    drop_columns = [a for a in nf_fields if a not in parquet_fields]

    logger = logging.getLogger(program_name)
    logger.setLevel(loglevel)

    if not os.path.isfile(src_file):
        raise FileNotFoundError(src_file)

    logger.info(f'converting {src_file}')
    start = time.time()

    # --- Use custom temp directory if specified in config ---
    custom_temp_dir = config.get('temp_dir') # Get temp_dir path from config, defaults to None

    # Create a temp file for the intermediate CSV, using custom dir if provided
    # Use try-except to handle potential errors during temp file creation
    tmp_filename = None
    tmp_parquetfile = None
    try:
        tmp_file_csv, tmp_filename = tempfile.mkstemp(dir=custom_temp_dir)
        os.close(tmp_file_csv)
        logger.debug(f"Created temporary CSV file: {tmp_filename}")
    except Exception as e:
        logger.error(f"Failed to create temporary CSV file in '{custom_temp_dir or 'default temp'}': {e}", exc_info=True)
        return # Cannot proceed without temp file

    # Ensure timestamps stay in UTC rather than converted to local TZ
    new_env = dict(os.environ)
    new_env['TZ'] = 'UTC'

    try:
        with open(tmp_filename, 'a', encoding='utf-8') as f:
            if config['use_fmt']:
                subprocess.run(['nfdump', '-r', src_file, '-o', fmt_str, '-q'], stdout=f, env=new_env, check=True) # Added check=True
            else:
                subprocess.run(['nfdump', '-r', src_file, '-o', 'csv', '-q'], stdout=f, env=new_env, check=True) # Added check=True
    except subprocess.CalledProcessError as e:
        logger.error(f"nfdump failed for {src_file} (Return code: {e.returncode})")
        logger.error(f"nfdump command: {' '.join(e.cmd)}")
        if e.stderr: # Check if stderr has content
            logger.error(f"nfdump stderr: {e.stderr}")
        # --- Removed temporary files on error ---
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return # Early exit
    except Exception as e:
        logger.error(f'Error running nfdump for {src_file} : {e}', exc_info=True)
        # --- Removed temporary files on error ---
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return # Early exit

    duration = time.time() - start
    info_return['toCSV'] = duration
    logger.debug(f"{src_file} to CSV in {duration:.2f}s")

    if store_copy_dir:
        try:
            dest_csv = f"{store_copy_dir}/{os.path.basename(src_file)}.csv"
            logger.debug(f"storing copy of temp CSV file in {dest_csv}")
            shutil.copyfile(tmp_filename, dest_csv)
        except Exception as e:
             logger.warning(f"Could not copy temp CSV to {store_copy_dir}: {e}")


    # Create a temp file for the parquet file, using custom dir if provided
    try:
        tmp_file_pq, tmp_parquetfile = tempfile.mkstemp(dir=custom_temp_dir)
        os.close(tmp_file_pq)
        logger.debug(f"Created temporary Parquet file: {tmp_parquetfile}")
    except Exception as e:
        logger.error(f"Failed to create temporary Parquet file in '{custom_temp_dir or 'default temp'}': {e}", exc_info=True)
        # --- Removed temporary CSV file on error ---
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return # Cannot proceed

    start = time.time()
    pqwriter = None

    # --- Removed protostrings table creation ---
    # Create a table with all protocols as strings to use for creating a string column
    # of the protocol value by doing a join of the flows and protostrings table
    # protostrings = pa.table({
    #     'pr': [i for i in range(len(IP_PROTO_STR))],
    #     'prs': IP_PROTO_STR,
    # })

    try:
        # Version 1.75-release of nfdump still outputs a header line when using -q option
        # This messes up the conversion to parquet since every column is then assumed to be a string
        # quick fix is to set skip_rows to 1 (rather than default 0)

        # read first line to determine if it is a header line
        skip_rows = 0
        with open(tmp_filename) as fp:
            header = fp.readline()
            if header.startswith('firstSeen'): # More robust check for nfdump CSV header
                skip_rows = 1
                logger.debug("csv exported by nfdump still contains header line, skipping")

        with pyarrow.csv.open_csv(input_file=tmp_filename,
                                  read_options=pyarrow.csv.ReadOptions(
                                      block_size=block_size,
                                      column_names=parquet_fields if config['use_fmt'] else nf_fields,
                                      skip_rows=skip_rows)
                                  ) as reader:
            chunk_nr = 0
            for next_chunk in reader:
                chunk_nr += 1
                if next_chunk is None:
                    break
                table = pa.Table.from_batches([next_chunk])

                if not config['use_fmt']:
                    try:
                        table = table.drop(drop_columns)
                    except KeyError as ke: # Catch if a column to drop is already missing
                        logger.warning(f"KeyError while dropping columns (column might be missing): {ke}")


                # --- Removed join with protostrings ---
                # Convert pr value to a string as well
                # table = table.join(protostrings, keys="pr")

                # Append column with this flowsource's name
                table = table.append_column(
                    'flowsrc',
                    [[config['flowsrc']] * table.column('te').length()])

                if not pqwriter:
                    pqwriter = pq.ParquetWriter(tmp_parquetfile, table.schema)

                pqwriter.write_table(table)

    except pyarrow.lib.ArrowInvalid as e:
        logger.error(f"ArrowInvalid error processing CSV {tmp_filename}: {e}", exc_info=True)
        # --- Removed temporary files on error ---
        if pqwriter: pqwriter.close() # Close writer if open
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return # Early exit
    except Exception as e: # Generic catch for other pyarrow/IO errors
        logger.error(f"Error converting CSV to Parquet for {src_file}: {e}", exc_info=True)
        if pqwriter: pqwriter.close() # Close writer if open
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        if tmp_filename and os.path.exists(tmp_filename): os.remove(tmp_filename)
        return # Early exit


    if pqwriter:
        pqwriter.close()

    duration = time.time() - start
    info_return['toParquet'] = duration
    logger.debug(f"{src_file} CSV to Parquet in {duration:.2f}s")
    if store_copy_dir:
        try:
            dest_parquet = f"{store_copy_dir}/{os.path.basename(src_file)}.parquet"
            logger.debug(f"storing copy of temp Parquet file in {dest_parquet}")
            shutil.copyfile(tmp_parquetfile, dest_parquet)
        except Exception as e:
            logger.warning(f"Could not copy temp Parquet to {store_copy_dir}: {e}")

    logger.debug(f"{src_file} Removing temporary CSV file: {tmp_filename}")
    # Remove temporary CSV file
    if tmp_filename and os.path.exists(tmp_filename):
        try:
            os.remove(tmp_filename)
        except OSError as e:
            logger.warning(f"Could not remove temporary CSV file {tmp_filename}: {e}")
            tmp_filename = None # Avoid trying to remove again in final cleanup

    # Import the parquet file into clickhouse
    start = time.time()
    try:
        with open(tmp_parquetfile, 'rb') as f:
            cmd, new_env = cmd_env_from_config(config)
            cmd.append("--query")
            cmd.append(f"INSERT INTO {config['ch_table']} FORMAT Parquet")
            try:
                process = subprocess.run(cmd, env=new_env, stdin=f, capture_output=True, text=False, check=False) # text=False for binary stdin
                # Decode stderr if it exists
                stderr_output = process.stderr.decode('utf-8', errors='replace').strip() if process.stderr else ""
                stdout_output = process.stdout.decode('utf-8', errors='replace').strip() if process.stdout else ""

                if process.returncode != 0:
                    logger.error(f"clickhouse-client error during INSERT for {src_file} (Code: {process.returncode}):")
                    if stderr_output: logger.error(f"STDERR: {stderr_output}")
                    if stdout_output: logger.error(f"STDOUT: {stdout_output}")
                    # --- Removed temporary parquet file on error ---
                    if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
                    return # Early exit
                # Log warnings from stderr even on success
                elif stderr_output:
                    logger.warning(f"clickhouse-client stderr on successful INSERT for {src_file}: {stderr_output}")


            except Exception as e:
                logger.error(f"Error during subprocess run for clickhouse-client INSERT: {e}", exc_info=True)
                # --- Removed temporary parquet file on error ---
                if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
                return # Early exit

    except FileNotFoundError:
        logger.error(f"Temporary parquet file {tmp_parquetfile} not found for import.")
        # No need to remove tmp_parquetfile here, it doesn't exist
        tmp_parquetfile = None # Avoid trying to remove again in final cleanup
        return # Early exit
    except Exception as e:
        logger.error(f'Error inserting into clickhouse: {e}', exc_info=True) # Added exc_info
        # --- Removed temporary parquet file on error ---
        if tmp_parquetfile and os.path.exists(tmp_parquetfile): os.remove(tmp_parquetfile)
        return # Early exit

    duration = time.time() - start
    info_return['toCH'] = duration
    logger.debug(f"Parquet ingest in CH in {duration:.2f}s")

    # Remove the temporary parquet file
    logger.debug(f"{src_file} Removing temporary Parquet file: {tmp_parquetfile}")
    if tmp_parquetfile and os.path.exists(tmp_parquetfile):
        try:
            os.remove(tmp_parquetfile)
        except OSError as e:
             logger.warning(f"Could not remove temporary Parquet file {tmp_parquetfile}: {e}")


    # --- Add total duration calculation ---
    info_return['total_duration'] = time.time() - start_total
    return info_return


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

    pp = pprint.PrettyPrinter(indent=4)

    # logger = logging.getLogger(program_name) # Logger is initialized later
    logfile = None

    parser = parser_add_arguments()
    args = parser.parse_args()

    if not args.c:
        if not args.b and not args.imports:
            parser.error("No basedir or imports provided. Provide either a basedir, imports or a configuration file")
            exit(1) # Changed from sys.exit to exit for consistency

    watches = list()

    workers = int(args.j)

    if args.l:
        logfile = args.l

    flowsrc = '0' # Default flowsrc as string
    if args.f:
        flowsrc = args.f

    db_tbl='test.testflows'
    if args.d:
        db_tbl = args.d

    # Logger setup happens after potential config file read
    # logger = get_logger(logfile=logfile, debug=args.debug)

    # Initialize logger early if not using config, or for config file path issues
    # This ensures logger is available for early error messages like invalid basedir
    if not args.c:
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (CLI mode) ---")


    if args.b and not os.path.isdir(args.b):
        # Use logger if initialized, otherwise print
        if 'logger' in globals() and logger.hasHandlers():
            logger.error(f"Directory to watch ({args.b}) not found or not a directory")
        else:
            print(f"ERROR: Directory to watch ({args.b}) not found or not a directory")
        exit(2)

    if args.b: # This implies not using -c for this specific watch setup
        watches.append({'watchdir': args.b,
                        'flowsrc': flowsrc, # Use parsed flowsrc
                        'ch_host': args.host,
                        'ch_secure': False, # CLI default
                        'ch_verify': True,  # CLI default
                        'ch_user': args.user,
                        'ch_password': args.password,
                        'ch_table': db_tbl,  # Use parsed db_tbl
                        'ch_ttl': 365,       # CLI default
                        'use_fmt': args.n,
                        'temp_dir': None,    # CLI default
                        'workers': workers, # Use global workers for CLI mode
                        # Add stability defaults for CLI mode if not using config
                        'stability_delay_seconds': 5,
                        'stability_max_checks': 10,
                        'stability_check_interval_seconds': 1.0
                        })

    # See if we have a config file
    if args.c and os.path.isfile(args.c):
        config = configparser.ConfigParser()
        config.read(args.c)
        try:
            # Override logfile from CLI if specified in config DEFAULT
            logfile_cfg = config.get('DEFAULT', 'logfile', fallback=logfile) # Use get with fallback
            if logfile_cfg != logfile: # Update if different
                logfile = logfile_cfg
                # Re-initialize logger if logfile changed due to config
                logger = get_logger(logfile=logfile, debug=args.debug)
        except KeyError:
            pass # Keep logfile from CLI if not in DEFAULT or no DEFAULT section

        # Initialize/Re-initialize logger here (after config read, before potential error exits during config parse)
        # This ensures logger uses config settings if available.
        if 'logger' not in globals() or not logger.hasHandlers() or (logfile_cfg and logfile_cfg != logger.handlers[0].baseFilename if logger.handlers and isinstance(logger.handlers[0], logging.handlers.RotatingFileHandler) else False) :
             logger = get_logger(logfile=logfile, debug=args.debug)

        logger.info(f"--- {program_name} v{VERSION} Starting (Config mode: {args.c}) ---")

        # Reset watches if using config file, as CLI watches are not used then
        watches = []
        for section in config.sections():
            if section == 'DEFAULT': continue # Skip DEFAULT section for watches
            try:
                # Read config section into a dictionary
                watch_config = dict(config[section])
                # Add flowsrc identifier (section name)
                watch_config['flowsrc'] = section

                # --- Add stability check parameters from config ---
                watch_config['stability_delay_seconds'] = config.getint(section, 'stability_delay_seconds', fallback=5)
                watch_config['stability_max_checks'] = config.getint(section, 'stability_max_checks', fallback=10)
                watch_config['stability_check_interval_seconds'] = config.getfloat(section, 'stability_check_interval_seconds', fallback=1.0)

                # --- Read temp_dir from config ---
                watch_config['temp_dir'] = config.get(section, 'temp_dir', fallback=None)

                # Validate required keys
                if 'watchdir' not in watch_config or not os.path.isdir(watch_config['watchdir']):
                     logger.warning(f"Config Warning: 'watchdir' missing or invalid in section [{section}] of {args.c}. Skipping watch.")
                     continue
                if 'ch_table' not in watch_config:
                     logger.warning(f"Config Warning: 'ch_table' missing in section [{section}] of {args.c}. Skipping watch.")
                     continue

                # --- Validate temp_dir if specified ---
                temp_dir_path = watch_config['temp_dir']
                if temp_dir_path: # Only check if a path was actually provided
                    if not os.path.isdir(temp_dir_path):
                        logger.warning(f"Config Warning: Configured temp_dir '{temp_dir_path}' in section [{section}] is not a valid directory. Using system default.")
                        watch_config['temp_dir'] = None # Reset to None so convert uses default
                    elif not os.access(temp_dir_path, os.W_OK):
                         logger.warning(f"Config Warning: Configured temp_dir '{temp_dir_path}' in section [{section}] is not writable. Using system default.")
                         watch_config['temp_dir'] = None # Reset to None so convert uses default
                    else:
                        logger.info(f"Using custom temporary directory for section [{section}]: {temp_dir_path}")


                # Set defaults for optional keys if they are missing, using config.get with fallback
                watch_config['ch_host'] = config.get(section, 'ch_host', fallback=None)
                watch_config['ch_user'] = config.get(section, 'ch_user', fallback=None)
                watch_config['ch_password'] = config.get(section, 'ch_password', fallback=None)
                watch_config['ch_ttl'] = config.getint(section, 'ch_ttl', fallback=365)
                watch_config['workers'] = config.getint(section, 'workers', fallback=1) # Section specific workers

                # use_fmt: config section > CLI -n > default (False)
                use_fmt_default = args.n # default to CLI if not in config
                watch_config['use_fmt'] = config.getboolean(section, 'use_fmt', fallback=use_fmt_default)

                # Convert boolean/int types explicitly, using config.getboolean with fallback
                watch_config['ch_secure'] = config.getboolean(section, 'ch_secure', fallback=False)
                watch_config['ch_verify'] = config.getboolean(section, 'ch_verify', fallback=True)

                watches.append(watch_config)

            except (KeyError, configparser.NoOptionError) as e: # Catch missing options as well
                logger.warning(f"Config Warning: Missing or invalid key/option '{e}' in section [{section}] of {args.c}")
            except ValueError as e:
                 logger.warning(f"Config Warning: Invalid value in section [{section}] of {args.c}: {e}")

        # Recalculate total workers from config file sections if config is used
        # If CLI workers were set, they are ignored if a config file is used.
        # Each watch can have its own worker count, but the pool is global.
        # We will use the 'workers' from the *first* watch config for the global pool,
        # or sum them if that's the desired logic (current setup uses global args.j or first config).
        # For simplicity with current Pool, let's use the workers from the first valid watch config, or global default.
        if watches:
            workers = watches[0].get('workers', workers) # Use workers from first config, else existing workers (from CLI or default)
        # Or, if you intend to sum workers for a larger pool:
        # workers = sum(w.get('workers', 1) for w in watches) if watches else workers
        # Ensure at least one worker
        if workers <= 0: workers = 1


    # Initialize logger if not already done (e.g. no config file and no -b initially)
    if 'logger' not in globals() or not logger.hasHandlers():
        logger = get_logger(logfile=logfile, debug=args.debug)
        logger.info(f"--- {program_name} v{VERSION} Starting (Fallback logger init) ---")

    if len(watches) == 0 and not args.imports:
        logger.error("No directories to watch or files to import, exiting.")
        exit(1)

    # flowsrc is required for imports, db_tbl has a default.
    if args.imports and not args.f: # Flowsrc from CLI
        logger.error("A flowsrc ('-f') needs to be specified when importing files directly.")
        exit(1)

    logger.info(f"Initializing worker pool with {workers} workers")

    pool = Pool(workers, init_worker)

    if args.imports:
        # imports specified on the command line
        logger.info(f"Specified files to import into '{db_tbl}' with flowsrc='{flowsrc}':")

        # Create database and table if they do not already exist
        # For imports, use CLI args for DB config
        config_for_import = {'ch_host': args.host,
                             'ch_secure': False, # Not configurable via CLI for imports
                             'ch_verify': True,  # Not configurable via CLI for imports
                             'ch_user': args.user,
                             'ch_password': args.password,
                             'ch_table': db_tbl, # db_tbl from CLI or default
                             'flowsrc': flowsrc, # flowsrc from CLI
                             'ch_ttl': 365,      # Not configurable via CLI for imports
                             'use_fmt': args.n,  # From CLI
                             'temp_dir': None,   # Ensure temp_dir is None for imports via CLI
                             # Stability params aren't used for direct import, but add for completeness
                             'stability_delay_seconds': 5,
                             'stability_max_checks': 10,
                             'stability_check_interval_seconds': 1.0
                             }
        create_db_and_table(config_for_import) # Ensure table exists based on CLI args

        # Filter for files matching the pattern *before* logging/counting
        all_files_paths = [f for f in args.imports if f.is_file()] # Ensure Path objects are files
        import_files_str = [str(f) for f in all_files_paths if re.fullmatch(r'.*/nfcapd.\d{12}', str(f))]

        skipped_files_count = len(all_files_paths) - len(import_files_str)
        if skipped_files_count > 0:
            logger.warning(f"Skipped {skipped_files_count} files that did not match the 'nfcapd.YYYYMMDDHHMM' pattern or were not files.")

        logger.info(pprint.pformat(import_files_str)) # Log only valid files
        logger.info(f"{len(import_files_str)} files to import")
        total_to_process = len(import_files_str)
        processed_count = 0
        failed_count = 0

        if total_to_process == 0:
            logger.warning("No valid nfcapd files found in the import list.")
            pool.close()
            pool.join()
            exit(0)

        # --- Define callbacks for import mode ---
        # These need to be defined within main or passed the pool/counters if external
        results_list = [] # To store async results if needed for detailed tracking

        def import_completed_callback(result):
            nonlocal processed_count, total_to_process, failed_count, import_files_str, pool, config_for_import
            if result:
                 src = result.get('src','?')
                 dur = result.get('total_duration', 0)
                 logger.info(f"Completed import: {src} in {dur:.2f}s")
            else:
                 logger.warning("Import worker completed but returned None (potential early failure).")
                 # Note: if result is None, we don't know 'src', might need to pass it to callback if errors happen early in 'convert'

            processed_count += 1
            remaining = total_to_process - processed_count # This is total, not remaining in list
            logger.info(f"{len(import_files_str)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            if not sig_received:
                if import_files_str: # Check if list is not empty
                    imp = import_files_str.pop(0) # Process in order
                    res = pool.apply_async(convert, args=(imp, config_for_import, logger.level),
                                           callback=import_completed_callback,
                                           error_callback=import_error_callback)
                    results_list.append(res)
            else:
                logger.info("Signal received, not submitting new files for ingest (import mode).")

        def import_error_callback(error):
            nonlocal processed_count, failed_count, total_to_process, import_files_str, pool, config_for_import
            # The error object itself doesn't easily tell us *which* file failed if 'convert' fails very early.
            # For more robust error tracking per file, convert might need to always return src or raise specific error.
            logger.error(f"Error from worker pool during import: {error}", exc_info=True)
            failed_count += 1
            processed_count += 1 # Count as processed (attempted)
            remaining = total_to_process - processed_count
            logger.info(f"{len(import_files_str)} left in queue, {processed_count}/{total_to_process} processed, {failed_count} failed")

            if not sig_received:
                if import_files_str:
                    imp = import_files_str.pop(0) # Process in order
                    res = pool.apply_async(convert, args=(imp, config_for_import, logger.level),
                                           callback=import_completed_callback,
                                           error_callback=import_error_callback)
                    results_list.append(res)
            else:
                logger.info("Signal received, not submitting new files for ingest (import mode).")
        # --- End of callback definitions for import mode ---


        init_sub_nr = min(workers, len(import_files_str))
        logger.info(f"Submitting initial {init_sub_nr} import tasks...")
        for _ in range(init_sub_nr):
            if import_files_str: # Check list before pop
                f = import_files_str.pop(0) # Process in order
                res = pool.apply_async(convert, args=(f, config_for_import, logger.level),
                                 callback=import_completed_callback,
                                 error_callback=import_error_callback)
                results_list.append(res)

        try:
            while processed_count < total_to_process and not sig_received:
                # logger.debug(f"Waiting for imports... Processed: {processed_count}/{total_to_process}")
                # Check if all submitted tasks are done; this can be more complex
                # For now, relying on callbacks to submit new tasks and counter.
                time.sleep(2)
                # An alternative way to wait for tasks in the pool:
                # for res_obj in results_list:
                #    if not res_obj.ready():
                #        res_obj.wait(timeout=1) # Wait briefly
                # results_list = [r for r in results_list if not r.ready()] # Keep only pending

        except KeyboardInterrupt: # Already handled by signal_handler, but good for direct Ctrl+C
            logger.info("KeyboardInterrupt during import wait loop.")
            sig_received = True # Ensure flag is set
        finally:
            logger.info("Import loop finished or interrupted. Closing pool.")
            pool.close()
            pool.join()
            logger.info(f"Import finished. Total attempted: {processed_count}, Succeeded: {processed_count - failed_count}, Failed: {failed_count}")

    else:
        # no imports specified on the command line, so setting up watches
        observer = Observer()
        for watch_idx, watch_conf in enumerate(watches):
            # Each watch_conf is a dictionary from the 'watches' list
            # The 'config' parameter for Handler and create_db_and_table is this specific watch_conf
            logger.info(f"Setting up watch #{watch_idx + 1} for directory: {watch_conf['watchdir']}")
            create_db_and_table(watch_conf) # Pass the specific config for this watch
            
            # Ensure stability parameters are present in watch_conf for the Handler
            # Defaults are already set when parsing config or CLI, but good to be explicit if needed
            watch_conf.setdefault('stability_delay_seconds', 5)
            watch_conf.setdefault('stability_max_checks', 10)
            watch_conf.setdefault('stability_check_interval_seconds', 1.0)

            event_handler = Handler(pool, watch_conf) # Pass the specific config
            observer.schedule(event_handler, watch_conf['watchdir'], recursive=True)
            logger.info(f"Watching {watch_conf['watchdir']} (flowsrc='{watch_conf['flowsrc']}') for table '{watch_conf['ch_table']}'")


        observer.start()
        try:
            while not sig_received:
                time.sleep(1)
        except KeyboardInterrupt: # Already handled by signal_handler
            logger.info("KeyboardInterrupt during observer loop.")
            sig_received = True # Ensure flag is set
        finally:
            logger.info("Stopping observer and closing pool (watch mode)...")
            observer.stop()
            observer.join()
            pool.close()
            pool.join()
            logger.info("Observer stopped, pool closed. Exiting.")


###############################################################################
if __name__ == '__main__':
    # Run the main process
    main()