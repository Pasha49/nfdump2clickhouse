#!/bin/bash

#./convert_v5-v9.sh path_to_v5_dir path_to_v9_dir #The same path can be used

# Configuration
LOG_FILE="${dest_dir}/conversion_$(date +%Y%m%d_%H%M%S).log"
MAX_LOG_FILES=5
TEMP_SUFFIX=".temp_nfdump"

# Logging functions
log() {
    local level="$1"
    local message="$2"
    local timestamp=$(date "+%Y-%m-%d %H:%M:%S")
    echo "[${timestamp}] [${level}] ${message}" | tee -a "$LOG_FILE"
}

rotate_logs() {
    local log_dir="$1"
    ls -t "${log_dir}"/conversion_*.log | tail -n +$((MAX_LOG_FILES+1)) | xargs rm -f 2>/dev/null
}

cleanup() {
    local temp_file="$1"
    [ -f "$temp_file" ] && rm -f "$temp_file"
    log "INFO" "Temporary file deleted: ${temp_file}"
}

process_file() {
    local input_file="$1"
    local filename=$(basename "$input_file")
    local temp_file="${dest_dir}/$(basename "${filename}")${TEMP_SUFFIX}"

    if [[ "$filename" =~ ft-v05\.([0-9]{4})-([0-9]{2})-([0-9]{2})\.([0-9]{2})([0-9]{2})[0-9]{2}\+[0-9]{4} ]]; then
        local output_file="${dest_dir}/nfcapd.${BASH_REMATCH[1]}${BASH_REMATCH[2]}${BASH_REMATCH[3]}${BASH_REMATCH[4]}${BASH_REMATCH[5]}"

        log "INFO" "Processing: ${filename} -> $(basename "$output_file")"

        # Conversion to temporary file
        log "INFO" "Starting ft2nfdump -> temporary file"
        if ! ft2nfdump -r "$input_file" -w "$temp_file" > >(while read line; do log "FT2NFDUMP" "$line"; done) 2>&1; then
            log "ERROR" "ft2nfdump error for file: ${filename}"
            cleanup "$temp_file"
            return 1
        fi

        # Conversion to final file
        log "INFO" "Starting nfdump from temporary file"
        if ! nfdump -r "$temp_file" -w "$output_file" -z=zstd > >(while read line; do log "NFDUMP" "$line"; done) 2>&1; then
            log "ERROR" "nfdump error for file: $(basename "$output_file")"
            cleanup "$temp_file"
            return 1
        fi

        cleanup "$temp_file"
        log "SUCCESS" "Successfully processed: ${filename}"
    else
        log "ERROR" "Invalid date format: ${filename}"
        return 1
    fi
    return 0
}

# Main code
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <source_folder> <destination_folder>"
    exit 1
fi

source_dir="$1"
dest_dir="$2"

[ ! -d "$source_dir" ] && { echo "Error: source folder doesn't exist"; exit 1; }
mkdir -p "$dest_dir" || exit 1

LOG_FILE="${dest_dir}/conversion_$(date +%Y%m%d_%H%M%S).log"
log "INFO" "Starting processing. Source: ${source_dir}, Destination: ${dest_dir}"

processed=0
errors=0
for file in "$source_dir"/ft-v05.*; do
    [ -f "$file" ] || continue

    if process_file "$file"; then
        ((processed++))
    else
        ((errors++))
    fi
done

rotate_logs "$dest_dir"
log "INFO" "Completed. Success: ${processed}, Errors: ${errors}"
echo "Logs saved to: ${LOG_FILE}"
