#!/bin/bash
# -*- coding: utf-8 -*-

# ./check_days.sh               # Checking today and yesterday
# ./check_days.sh 2025-04-15    # Checking a certain day
# ./check_days.sh [date] [output_dir] # Checking with output to file

# --- ClickHouse Configuration ---
CH_HOST="127.0.0.1"
CH_PORT="9000"
CH_USER="default"
CH_PASS="" # CAUTION: Password in script! Consider using config.xml or environment variables. (TODO)
CH_DB="nfdump"
CH_TABLE="flows"
CH_SECURE="" # Add --secure or other client options if needed

# --- Global variables for execute_ch_query function ---
# Used to return values from the function
declare -a QUERY_OUTPUT # Array for stdout lines
declare QUERY_STDERR    # String for stderr
declare status          # Return code

# Function to execute a ClickHouse query with error handling
# Accepts: Query string
# Returns: stdout line by line into QUERY_OUTPUT array, stderr into QUERY_STDERR, return code into status
# Usage: execute_ch_query "SELECT ..."
execute_ch_query() {
    local query="$1"
    # Reset previous values
    QUERY_OUTPUT=()
    QUERY_STDERR=""
    status=-1 # Default status - error

    local stderr_capture
    # Capture stderr and stdout
    # mapfile (readarray alias) reads lines into the QUERY_OUTPUT array
    # stderr is redirected to the temporary variable stderr_capture
    if ! mapfile -t QUERY_OUTPUT < <(clickhouse-client --host "${CH_HOST}" \
                                     --port "${CH_PORT}" \
                                     --user "${CH_USER}" \
                                     --password "${CH_PASS}" \
                                     ${CH_SECURE} \
                                     --query="${query}" 2> >(stderr_capture=$(cat); echo "$stderr_capture" >&2) ); then
        status=$? # Get the return code of clickhouse-client
        QUERY_STDERR="$stderr_capture"
    else
        status=0 # Successful execution
        QUERY_STDERR="$stderr_capture" # Stderr might contain warnings even with status 0
    fi
    # Ensure status is always set (even if mapfile finished without errors, but CH returned an error)
    [[ -z "$status" ]] && status=$?

}


# Function to check a single hour
# Accepts:
# $1: Start of the hour in 'YYYY-MM-DD HH:00:00' format (for logging)
# $2: Start of the hour in epoch seconds (UTC)
# $3: End of the hour (exclusive) in epoch seconds (UTC)
check_hour() {
    local hour_str_log="$1" # Time for the log (may differ from UTC due to date locale)
    local start_epoch="$2"
    local end_epoch="$3"
    local result_status="ERROR" # Assume error by default
    local result_detail=""
    local missing_minutes_list=""

    # --- Query 1: Check if all 60 minutes are present ---
    local COUNT_QUERY="
SELECT
    count(DISTINCT toStartOfMinute(ts)) = 60
FROM ${CH_DB}.${CH_TABLE}
WHERE ts >= toDateTime(${start_epoch}) -- Using UTC epoch
  AND ts < toDateTime(${end_epoch})   -- Using UTC epoch
FORMAT TabSeparated"

    # Execute the first query
    execute_ch_query "$COUNT_QUERY"
    local count_status=$status
    local count_result="${QUERY_OUTPUT[0]:-}" # Result (0 or 1) or empty string

    if [ $count_status -ne 0 ]; then
        result_status="ERROR"
        result_detail="Error during COUNT query. Code: $count_status. Stderr: $(echo "$QUERY_STDERR" | tr -d '\n')"
    elif [[ "$count_result" == "1" ]]; then
        result_status="OK"
        result_detail="All 60 minutes found."
    elif [[ "$count_result" == "0" ]]; then
        result_status="MISSING_DATA"
        result_detail="Missing minutes detected." # Will add details below

        # --- Query 2: Get the list of missing minutes ---
        local MISSING_MINUTES_QUERY="
WITH
    toDateTime(${start_epoch}) AS hour_start, -- DateTime in UTC
    toDateTime(${end_epoch}) AS hour_end     -- DateTime in UTC
SELECT
    -- Use %T for HH:MM:SS format. Format as UTC.
    formatDateTime(missing_minute, '%Y-%m-%d %T') AS missing_minute_str
FROM (
    SELECT arrayJoin(
        arrayFilter(
            x -> x NOT IN (
                SELECT DISTINCT toStartOfMinute(ts)
                FROM ${CH_DB}.${CH_TABLE}
                WHERE ts >= hour_start AND ts < hour_end
            ),
            arrayMap(x -> dateAdd(minute, x, hour_start), range(60))
        )
    ) AS missing_minute -- DateTime type
)
ORDER BY missing_minute_str -- Sort for convenience
FORMAT TabSeparated" # Each minute on a new line

        # Execute the second query
        execute_ch_query "$MISSING_MINUTES_QUERY"
        local missing_status=$status

        if [ $missing_status -ne 0 ]; then
            result_detail+=" Error getting list of minutes. Code: $missing_status. Stderr: $(echo "$QUERY_STDERR" | tr -d '\n')"
        else
            if [ ${#QUERY_OUTPUT[@]} -gt 0 ]; then
                # QUERY_OUTPUT contains an array of strings, each string is 'YYYY-MM-DD HH:MM:SS'
                # Join array elements with ", "
                missing_minutes_list=$(printf "%s, " "${QUERY_OUTPUT[@]}")
                # Remove the last ", "
                missing_minutes_list=${missing_minutes_list%, }
                result_detail+=" List of missing minutes (UTC): [${missing_minutes_list}]"
            else
                # This might happen if data appeared between the COUNT and MISSING_MINUTES queries
                result_detail+=" Failed to get the list of missing minutes (query returned 0 rows, although COUNT=0)."
                result_status="WARNING"
            fi
        fi
    else
        result_status="UNEXPECTED_OUTPUT"
        result_detail="Unexpected result from COUNT query: '$count_result'. Stderr: $(echo "$QUERY_STDERR" | tr -d '\n')"
    fi

    # Output the result for this hour
    # Use $hour_str_log, which was generated by the local date command
    echo "$(date +'%Y-%m-%d %H:%M:%S') | Hour: ${hour_str_log} | Status: ${result_status} | Details: ${result_detail}"
}

# Function to check all hours of a specified day
# Accepts:
# $1: Date in 'YYYY-MM-DD' format
check_single_day() {
    local check_date="$1"
    echo "--- Checking for ${check_date} ---"
    for hour in {00..23}; do
        # Start time of the hour for the log (in local timezone or as date is configured)
        local hour_start_str_log="${check_date} ${hour}:00:00"
        # Check if date can process this string
        local start_ts_utc
        start_ts_utc=$(date -d "${hour_start_str_log}" +%s 2>/dev/null) # -u deleted
        if [ $? -ne 0 ]; then
             echo "$(date +'%Y-%m-%d %H:%M:%S') | Hour: ${hour_start_str_log} | Status: ERROR | Details: Failed to convert time '$hour_start_str_log' to epoch." # -u deleted
             continue # Continue to the next hour
        fi
        local end_ts_utc=$((start_ts_utc + 3600)) # Next hour UTC
        check_hour "${hour_start_str_log}" "${start_ts_utc}" "${end_ts_utc}"
        sleep 0.1 # Small pause to avoid overloading ClickHouse/network
    done
}

# --- Main logic ---

TARGET_DATE=""
OUTPUT_DIR=""

# Command line argument processing
if [ "$#" -ge 1 ]; then
    # Check if the first argument looks like a YYYY-MM-DD date
    if [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] && date -d "$1" > /dev/null 2>&1; then
        TARGET_DATE=$(date -d "$1" +%Y-%m-%d) # Normalize format just in case
        echo "--- Requested ClickHouse data check for the specified date: ${TARGET_DATE} ---"
        
        # Check if second argument is output directory
        if [ "$#" -ge 2 ]; then
            OUTPUT_DIR="$2"
            # Check if directory exists and is writable
            if [ ! -d "$OUTPUT_DIR" ]; then
                echo "Error: Output directory '$OUTPUT_DIR' does not exist." >&2
                exit 1
            fi
            if [ ! -w "$OUTPUT_DIR" ]; then
                echo "Error: Output directory '$OUTPUT_DIR' is not writable." >&2
                exit 1
            fi
        fi
    else
        # First argument is not a date, check if it's output directory
        if [ "$#" -eq 1 ] && [ -d "$1" ]; then
            OUTPUT_DIR="$1"
            if [ ! -w "$OUTPUT_DIR" ]; then
                echo "Error: Output directory '$OUTPUT_DIR' is not writable." >&2
                exit 1
            fi
        else
            echo "Error: Invalid arguments." >&2
            echo "Usage: $0 [YYYY-MM-DD] [output_dir]" >&2
            echo "       $0 [output_dir]" >&2
            exit 1
        fi
    fi
fi

# If output directory is specified, prepare to write to file
if [ -n "$OUTPUT_DIR" ]; then
    OUTPUT_FILE="${OUTPUT_DIR}/$(date +'%Y-%m-%d').log"
    # Clear the file if it exists
    > "$OUTPUT_FILE"
    # Redirect all output to both console and file
    exec > >(tee -a "$OUTPUT_FILE") 2>&1
    echo "--- Output will be saved to: ${OUTPUT_FILE} ---"
fi

# Perform check depending on the presence of TARGET_DATE
if [ -n "${TARGET_DATE}" ]; then
    # Specific date provided - check only that day (all 24 hours)
    check_single_day "${TARGET_DATE}"
else
    # Date not specified - perform check for yesterday and today (default behavior)
    echo "--- Starting ClickHouse data check for yesterday and today (date not specified) ---"

    # --- Check yesterday ---
    yesterday_date=$(date -d 'yesterday' +%Y-%m-%d)
    check_single_day "${yesterday_date}"

    # --- Check today ---
    today_date=$(date +%Y-%m-%d)
    current_hour=$(date +%H)
    # Convert hour to a number to avoid issues with '08', '09' (interpreted as octal)
    current_hour_num=$((10#$current_hour))

    echo "--- Checking for ${today_date} (up to ${current_hour}:00) ---"
    if [ $current_hour_num -eq 0 ]; then
        echo "$(date +'%Y-%m-%d %H:%M:%S') | Current day just started, no completed hours to check yet."
    else
        # Check hours from 00 up to (current hour - 1)
        for hour_num in $(seq 0 $((current_hour_num - 1)) ); do
            # Format the hour back to two digits with a leading zero
            hour=$(printf "%02d" ${hour_num})
            hour_start_str_log="${today_date} ${hour}:00:00"
            # Check if date can process this string
            start_ts_utc=$(date -d "${hour_start_str_log}" +%s 2>/dev/null)
             if [ $? -ne 0 ]; then
                echo "$(date +'%Y-%m-%d %H:%M:%S') | Hour: ${hour_start_str_log} | Status: ERROR | Details: Failed to convert time '$hour_start_str_log' to epoch."
                continue # Continue to the next hour
            fi
            end_ts_utc=$((start_ts_utc + 3600))
            check_hour "${hour_start_str_log}" "${start_ts_utc}" "${end_ts_utc}"
            sleep 0.1 # Pause
        done
    fi
fi

echo "--- Check completed ---"

exit 0