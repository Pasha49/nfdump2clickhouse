#!/bin/bash

#This script identifies "old" partitions (older than a configurable `TTL_DAYS` setting) that typically consist of a single data part 
#(though this condition is optional in the query). For each such identified partition, 
#it then explicitly triggers a final merge using the `OPTIMIZE TABLE ... PARTITION '...' FINAL;` command. 
#This forced merge ensures that TTL rules are evaluated and expired data is removed.

#cron:
#0 2 * * * /full/path/to/your/script/ttl_low_parts_optimize.sh >> /full/path/to/your/logs/optimize_ttl.log 2>&1

# Configuration (matching your existing script's variable names)
CH_HOST="127.0.0.1"
CH_PORT="9000"
CH_USER="default"
CH_PASS="" # CAUTION: Password in script! Consider using config.xml or environment variables.
CH_DB="nfdump"
CH_TABLE="flows"
CH_SECURE="" # Add --secure or other client options if needed (e.g., for TLS)

TTL_DAYS=365 # Your TTL in days for considering partitions as "old"

# --- Construct clickhouse-client command with authentication and secure parameters ---
# Base command
CLIENT_CMD_BASE="clickhouse-client"
# Options to be built
CLIENT_CMD_OPTS=""

# Add host if specified
if [ -n "$CH_HOST" ]; then
    CLIENT_CMD_OPTS="$CLIENT_CMD_OPTS --host=${CH_HOST}"
fi

# Add port if specified
if [ -n "$CH_PORT" ]; then
    CLIENT_CMD_OPTS="$CLIENT_CMD_OPTS --port=${CH_PORT}"
fi

# Add user if specified
if [ -n "$CH_USER" ]; then
    CLIENT_CMD_OPTS="$CLIENT_CMD_OPTS --user=${CH_USER}"
fi

# Add password if specified.
# If CH_PASS is empty, the --password flag is not added.
if [ -n "$CH_PASS" ]; then
    CLIENT_CMD_OPTS="$CLIENT_CMD_OPTS --password=${CH_PASS}"
fi

# Add secure options if specified (e.g., --secure)
if [ -n "$CH_SECURE" ]; then
    CLIENT_CMD_OPTS="$CLIENT_CMD_OPTS ${CH_SECURE}" # Note: CH_SECURE can contain multiple options
fi

# Final clickhouse-client command string
CLICKHOUSE_CLIENT_CMD="${CLIENT_CMD_BASE} ${CLIENT_CMD_OPTS}"
# --- End of command construction ---


# Get current date for logging
current_date_log=$(date '+%Y-%m-%d %H:%M:%S')

echo "[$current_date_log] Starting TTL optimization script."
echo "[$current_date_log] Configuration: DB=${CH_DB}, TABLE=${CH_TABLE}, TTL_DAYS=${TTL_DAYS}"

# SQL query to find partitions older than TTL_DAYS and optionally with a single part.
# Partition name is assumed to be in YYYYMMDD format.
query_partitions_to_optimize="
SELECT
    partition
FROM system.parts
WHERE
    database = '${CH_DB}'
    AND table = '${CH_TABLE}'
    AND active
    AND parseDateTimeBestEffort(partition) < date_sub(DAY, ${TTL_DAYS}, today())
GROUP BY partition
HAVING count() = 1 -- Optional: only if the partition consists of a single part
ORDER BY partition ASC;
"

echo "[$current_date_log] Querying for partitions to optimize..."
# Execute the query to get the list of partitions
partitions_to_optimize=$($CLICKHOUSE_CLIENT_CMD --database "$CH_DB" --query "$query_partitions_to_optimize" --format "TSV" 2>/dev/null)

# Check if the query command was successful
if [ $? -ne 0 ]; then
    echo "[$current_date_log] ERROR: Failed to query partitions from ClickHouse. Check connection, credentials, and CH_SECURE options."
    exit 1
fi

if [ -z "$partitions_to_optimize" ]; then
    echo "[$current_date_log] No partitions found that are older than TTL (${TTL_DAYS} days) and have a single part."
    echo "[$current_date_log] Script finished."
    exit 0
fi

echo "[$current_date_log] Found partitions to optimize:"
echo "$partitions_to_optimize"
echo ""

# Iterate over each found partition and run OPTIMIZE
echo "$partitions_to_optimize" | while IFS= read -r partition_name; do
    if [ -n "$partition_name" ]; then # Check if the line (partition_name) is not empty
        current_op_time=$(date '+%Y-%m-%d %H:%M:%S')
        echo "[$current_op_time] Optimizing partition: '$partition_name' for table ${CH_DB}.${CH_TABLE}..."
        optimize_query="OPTIMIZE TABLE ${CH_DB}.${CH_TABLE} PARTITION '${partition_name}' FINAL;"

        # Execute the OPTIMIZE command
        optimize_output=$($CLICKHOUSE_CLIENT_CMD --database "$CH_DB" --query "$optimize_query" 2>&1)
        optimize_status=$?

        if [ $optimize_status -eq 0 ]; then
            echo "[$current_op_time] Successfully optimized partition: '$partition_name'."
        else
            echo "[$current_op_time] ERROR: Failed to optimize partition: '$partition_name'."
            echo "[$current_op_time] ClickHouse output: $optimize_output"
        fi
        echo "[$current_op_time] -------------------------------------"
    fi
done

echo "[$current_date_log] TTL optimization script finished."
