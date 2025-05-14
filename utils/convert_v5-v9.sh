#!/bin/bash

# Script to convert NetFlow v5 files to nfdump format (presumably v9)
# Supports single directory processing and parent directory processing with subdirectories.

# Configuration
MAX_LOG_FILES=5
TEMP_SUFFIX=".temp_nfdump"
LOG_FILE="" # Will be set after destination directory is known

# Logging functions
log() {
    local level="$1"
    local message="$2"
    local timestamp
    timestamp=$(date "+%Y-%m-%d %H:%M:%S")
    # Ensure LOG_FILE is set before trying to write to it
    if [ -n "$LOG_FILE" ]; then
        echo "[${timestamp}] [${level}] ${message}" | tee -a "$LOG_FILE"
    else
        # Fallback to stdout if LOG_FILE is not yet defined (should only happen for very early messages)
        echo "[${timestamp}] [${level}] ${message}"
    fi
}

rotate_logs() {
    local log_dir="$1"
    if [ -d "$log_dir" ]; then
        # Sort files by modification time (ls -t), take all except the newest MAX_LOG_FILES
        ls -t "${log_dir}"/conversion_*.log 2>/dev/null | tail -n +$((MAX_LOG_FILES + 1)) | xargs -r rm -f 2>/dev/null
    else
        log "WARN" "Log directory ${log_dir} not found for rotation."
    fi
}

cleanup() {
    local temp_file="$1"
    if [ -f "$temp_file" ]; then
        if rm -f "$temp_file"; then
            log "INFO" "Temporary file deleted: ${temp_file}"
        else
            log "WARN" "Failed to delete temporary file: ${temp_file}"
        fi
    fi
}

process_file() {
    local input_file="$1"
    local current_processing_dest_dir="$2" # Destination directory for this specific file's output

    local filename
    filename=$(basename "$input_file")
    local temp_file="${current_processing_dest_dir}/$(basename "${filename}")${TEMP_SUFFIX}"
    local output_file

    # Regex to match ft-v05.YYYY-MM-DD.HHMMSS+TZ
    if [[ "$filename" =~ ft-v05\.([0-9]{4})-([0-9]{2})-([0-9]{2})\.([0-9]{2})([0-9]{2})[0-9]{2}(\+[0-9]{4}|Z)? ]]; then
        # Construct output filename nfcapd.YYYYMMDDHHMM
        output_file="${current_processing_dest_dir}/nfcapd.${BASH_REMATCH[1]}${BASH_REMATCH[2]}${BASH_REMATCH[3]}${BASH_REMATCH[4]}${BASH_REMATCH[5]}"

        log "INFO" "Processing: ${input_file} -> ${output_file}"

        # Conversion to temporary file
        log "INFO" "Starting ft2nfdump: ${filename} -> $(basename "$temp_file")"
        # Redirect stdout and stderr of ft2nfdump to the log function
        if ! ft2nfdump -r "$input_file" -w "$temp_file" > >(while IFS= read -r line; do log "FT2NFDUMP_OUT" "$line"; done) 2> >(while IFS= read -r line; do log "FT2NFDUMP_ERR" "$line"; done); then
            log "ERROR" "ft2nfdump failed for file: ${filename}. Check logs for FT2NFDUMP_ERR."
            cleanup "$temp_file"
            return 1
        fi
        log "INFO" "ft2nfdump completed for ${filename}"

        # Conversion to final file
        log "INFO" "Starting nfdump: $(basename "$temp_file") -> $(basename "$output_file")"
        # Redirect stdout and stderr of nfdump to the log function
        if ! nfdump -r "$temp_file" -w "$output_file" -z=zstd > >(while IFS= read -r line; do log "NFDUMP_OUT" "$line"; done) 2> >(while IFS= read -r line; do log "NFDUMP_ERR" "$line"; done); then
            log "ERROR" "nfdump failed for file: $(basename "$output_file") (from ${filename}). Check logs for NFDUMP_ERR."
            cleanup "$temp_file"
            # It's possible nfdump created a partial output_file, consider removing it
            [ -f "$output_file" ] && rm -f "$output_file" 
            return 1
        fi
        log "INFO" "nfdump completed for $(basename "$output_file")"

        cleanup "$temp_file"
        log "SUCCESS" "Successfully processed: ${filename} to ${output_file}"
    else
        log "ERROR" "Invalid filename format or unable to extract date: ${filename}"
        return 1
    fi
    return 0
}

show_help() {
    echo "Usage: $0 [OPTIONS] [source_folder] [destination_folder]"
    echo "       $0 [OPTIONS] -p <parent_source_folder> <base_destination_folder>"
    echo ""
    echo "Converts NetFlow v5 files (ft-v05.*) to nfdump format with zstd compression."
    echo ""
    echo "Options:"
    echo "  -h, --help             Show this help message and exit."
    echo "  -r                     Remove original source file after successful conversion."
    echo "  -p <parent_src_dir>    Process subdirectories within <parent_src_dir>."
    echo "                         Requires <base_dest_dir> to be specified."
    echo "                         Subdirectories are processed in reverse sorted order (newest first)."
    echo ""
    echo "Arguments (if -p is NOT used):"
    echo "  source_folder          Folder containing ft-v05.* files to convert."
    echo "  destination_folder     Folder where converted nfcapd.* files will be stored."
    echo "                         If only source_folder is provided, it's used for both."
    echo ""
    echo "Arguments (if -p IS used):"
    echo "  -p <parent_src_dir>    Parent folder. Subfolders here (e.g., YYYY-MM-DD) are processed."
    echo "  <base_dest_dir>        Base folder where corresponding subfolders with converted files"
    echo "                         will be created (e.g., <base_dest_dir>/YYYY-MM-DD/)."
    echo ""
    echo "Examples:"
    echo "  1. Convert files from /netflow/v5/today to /netflow/v9/today:"
    echo "     $0 /netflow/v5/today /netflow/v9/today"
    echo ""
    echo "  2. Convert files in /netflow/archive/2023-01-01, saving to the same folder:"
    echo "     $0 /netflow/archive/2023-01-01"
    echo ""
    echo "  3. Process all date-named subfolders in /netflow/v5_parent,"
    echo "     saving to corresponding subfolders in /netflow/v9_converted_parent,"
    echo "     and remove original files:"
    echo "     $0 -r -p /netflow/v5_parent /netflow/v9_converted_parent"
    echo ""
    echo "  4. Show this help:"
    echo "     $0 -h"
    echo "     $0 --help"
    echo "     $0"
    echo ""
    echo "Log files are created in the destination_folder or base_destination_folder."
    exit 0
}

# Default values for flags
remove_source_flag=false
parent_dir_processing=false
parent_source_dir_arg=""

# Handle --help manually as getopts does not support long options easily
for arg in "$@"; do
  if [ "$arg" == "--help" ]; then
    show_help
  fi
done

# If no arguments are provided at all, show help.
if [ "$#" -eq 0 ]; then
    show_help
fi

# Parse options
while getopts ":hrp:" opt; do
    case ${opt} in
        h)
            show_help
            ;;
        r)
            remove_source_flag=true
            ;;
        p)
            parent_dir_processing=true
            parent_source_dir_arg="${OPTARG}"
            ;;
        \?)
            echo "Invalid option: -$OPTARG" >&2
            echo "Run '$0 --help' for more information." >&2
            exit 1
            ;;
        :)
            echo "Option -$OPTARG requires an argument." >&2
            echo "Run '$0 --help' for more information." >&2
            exit 1
            ;;
    esac
done
shift $((OPTIND-1)) # Remove processed options from argument list

# This variable will hold the primary directory for logs
main_log_destination_dir=""

if [ "$parent_dir_processing" = true ]; then
    # Parent Directory Processing Mode
    if [ -z "$parent_source_dir_arg" ]; then
        # This should ideally be caught by getopts ':', but as a safeguard.
        echo "[ERROR] Parent source directory (-p) was specified but no path was given." >&2
        exit 1
    fi
    if [ ! -d "$parent_source_dir_arg" ]; then
        echo "[ERROR] Parent source directory '${parent_source_dir_arg}' does not exist or is not a directory." >&2
        exit 1
    fi

    if [ "$#" -ne 1 ]; then
        echo "[ERROR] When using -p <parent_src_dir>, you must also specify a <base_destination_dir>." >&2
        echo "Run '$0 --help' for more information." >&2
        exit 1
    fi
    base_dest_dir="$1"

    if ! mkdir -p "$base_dest_dir"; then
        echo "[ERROR] Could not create base destination directory: ${base_dest_dir}" >&2
        exit 1
    fi
    main_log_destination_dir="$base_dest_dir"
    LOG_FILE="${main_log_destination_dir}/conversion_parent_$(date +%Y%m%d_%H%M%S).log"

    log "INFO" "Parent directory processing. Parent Source: ${parent_source_dir_arg}, Base Destination: ${base_dest_dir}"
    if [ "$remove_source_flag" = true ]; then
        log "INFO" "Source files will be removed upon successful conversion."
    fi

    total_files_processed_all_dirs=0
    total_errors_all_dirs=0

    # Find subdirectories, sort them in reverse order (e.g., YYYY-MM-DD newer first)
    # Using -print0 and while read -d for safety with filenames/dirnames
    find "$parent_source_dir_arg" -mindepth 1 -maxdepth 1 -type d -print0 | sort -rz | while IFS= read -r -d $'\0' sub_dir_path; do
        sub_dir_name=$(basename "$sub_dir_path")
        current_source_dir="$sub_dir_path"
        current_dest_dir_for_subdir="${base_dest_dir}/${sub_dir_name}"

        log "INFO" "Processing subdirectory: ${current_source_dir} -> ${current_dest_dir_for_subdir}"
        if ! mkdir -p "$current_dest_dir_for_subdir"; then
            log "ERROR" "Could not create destination subdirectory ${current_dest_dir_for_subdir}. Skipping."
            ((total_errors_all_dirs++)) # Consider this an error at parent level
            continue
        fi

        processed_in_subdir=0
        errors_in_subdir=0

        # Check if current_source_dir actually contains ft-v05 files to avoid "no match" errors from glob
        if ! ls "${current_source_dir}"/ft-v05.* 1> /dev/null 2>&1; then
            log "INFO" "No ft-v05.* files found in ${current_source_dir}. Skipping."
            continue
        fi

        for file_to_process in "${current_source_dir}"/ft-v05.*; do
            [ -f "$file_to_process" ] || continue # Should be true due to glob, but good practice

            if process_file "$file_to_process" "$current_dest_dir_for_subdir"; then
                ((processed_in_subdir++))
                if [ "$remove_source_flag" = true ]; then
                    if rm -f "$file_to_process"; then
                        log "INFO" "Source file removed: $file_to_process"
                    else
                        log "WARN" "Failed to remove source file: $file_to_process"
                    fi
                fi
            else
                ((errors_in_subdir++))
            fi
        done
        log "INFO" "Subdirectory ${sub_dir_name} processed. Success: ${processed_in_subdir}, Errors: ${errors_in_subdir}"
        total_files_processed_all_dirs=$((total_files_processed_all_dirs + processed_in_subdir))
        total_errors_all_dirs=$((total_errors_all_dirs + errors_in_subdir))
    done

    rotate_logs "$main_log_destination_dir"
    log "INFO" "All subdirectories processed. Total files Success: ${total_files_processed_all_dirs}, Total files Errors: ${total_errors_all_dirs}"
    echo "Overall logs for parent processing saved to: ${LOG_FILE}"

else
    # Single Directory Processing Mode (no -p)
    source_dir=""
    dest_dir=""

    if [ "$#" -eq 1 ]; then
        source_dir="$1"
        dest_dir="$1"
    elif [ "$#" -eq 2 ]; then
        source_dir="$1"
        dest_dir="$2"
    else
        # This case should ideally be caught by initial $# -eq 0 or getopts error for invalid options
        echo "[ERROR] Invalid number of arguments for single directory mode." >&2
        echo "Run '$0 --help' for more information." >&2
        exit 1
    fi

    if [ ! -d "$source_dir" ]; then
        echo "[ERROR] Source folder '${source_dir}' does not exist or is not a directory." >&2
        exit 1
    fi
    if ! mkdir -p "$dest_dir"; then
        echo "[ERROR] Could not create destination directory: ${dest_dir}" >&2
        exit 1
    fi
    main_log_destination_dir="$dest_dir"
    LOG_FILE="${main_log_destination_dir}/conversion_$(date +%Y%m%d_%H%M%S).log"

    log "INFO" "Starting processing. Source: ${source_dir}, Destination: ${dest_dir}"
    if [ "$remove_source_flag" = true ]; then
        log "INFO" "Source files will be removed upon successful conversion."
    fi

    processed_count=0
    error_count=0

    # Check if source_dir actually contains ft-v05 files
    if ! ls "${source_dir}"/ft-v05.* 1> /dev/null 2>&1; then
        log "INFO" "No ft-v05.* files found in ${source_dir}."
    else
        for file_to_process in "${source_dir}"/ft-v05.*; do
            [ -f "$file_to_process" ] || continue

            if process_file "$file_to_process" "$dest_dir"; then
                ((processed_count++))
                if [ "$remove_source_flag" = true ]; then
                    if rm -f "$file_to_process"; then
                        log "INFO" "Source file removed: $file_to_process"
                    else
                        log "WARN" "Failed to remove source file: $file_to_process"
                    fi
                fi
            else
                ((error_count++))
            fi
        done
    fi

    rotate_logs "$main_log_destination_dir"
    log "INFO" "Processing completed. Success: ${processed_count}, Errors: ${error_count}"
    echo "Logs saved to: ${LOG_FILE}"
fi

exit 0