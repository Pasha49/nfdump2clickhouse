#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import ipaddress
import argparse
import sys

def convert_int_range_to_cidr(start_ip_int, end_ip_int):
    """
    Converts an integer IP range to a list of CIDR network strings.

    Args:
        start_ip_int: The starting IP address as an integer.
        end_ip_int: The ending IP address as an integer.

    Returns:
        A list of strings, where each string is a CIDR network notation
        covering part of the original range. Returns an empty list on error.
    """
    try:
        start_ip = ipaddress.ip_address(start_ip_int)
        end_ip = ipaddress.ip_address(end_ip_int)

        # Ensure start IP is not greater than end IP
        if start_ip > end_ip:
            # print(f"Warning: Start IP {start_ip} is greater than End IP {end_ip}. Skipping range.", file=sys.stderr)
            # Alternatively, could swap them:
            # start_ip, end_ip = end_ip, start_ip
             return [] # Skip invalid range

        # Use summarize_address_range to get the minimal set of CIDRs
        # It returns an iterator of ip_network objects
        cidr_networks = list(ipaddress.summarize_address_range(start_ip, end_ip))

        # Convert ip_network objects to strings
        return [str(net) for net in cidr_networks]

    except ValueError as e:
        print(f"Error converting integer range {start_ip_int}-{end_ip_int} to IP addresses: {e}", file=sys.stderr)
        return []
    except Exception as e:
        print(f"An unexpected error occurred during CIDR conversion for {start_ip_int}-{end_ip_int}: {e}", file=sys.stderr)
        return []

def process_csv(input_filename, output_filename):
    """
    Reads the input CSV (assuming no header), converts IP ranges to CIDR,
    and writes to the output CSV with a header, ensuring Unix line endings (\n).
    """
    print(f"Starting conversion from '{input_filename}' (no header expected) to '{output_filename}' (with header and Unix endings)...")
    processed_rows = 0
    output_rows = 0
    errors = 0

    try:
        # Open input and output files safely using 'with'
        # newline='' is important to prevent Python from doing its own newline translation on read/write
        with open(input_filename, 'r', newline='', encoding='utf-8') as infile, \
             open(output_filename, 'w', newline='', encoding='utf-8') as outfile: # Still use newline='' for open

            # Create CSV reader (reads from line 1)
            reader = csv.reader(infile)

            # Create CSV writer, explicitly setting Unix line terminator
            writer = csv.writer(
                outfile,
                quoting=csv.QUOTE_MINIMAL, # Quote only when necessary
                lineterminator='\n'        # Force Unix line endings (LF)
            )

            # --- Write Header Row to Output ---
            # This header matches the expected structure for the ClickHouse dictionary
            header = ['network', 'autonomous_system_number', 'autonomous_system_organization']
            writer.writerow(header)
            print("Output header written.")

            # --- Process Data Rows (starting from the first line of input) ---
            for i, row in enumerate(reader):
                processed_rows += 1
                line_num = i + 1 # 1-based line number for messages

                # Basic validation: check if row has at least 4 columns
                if len(row) < 4:
                    print(f"Warning: Skipping line {line_num}. Expected at least 4 columns, found {len(row)}: {row}", file=sys.stderr)
                    errors += 1
                    continue

                # Extract data - assuming format: start_int, end_int, asn, org_name
                # Apply strip() to each field to remove potential leading/trailing whitespace including '\r' from input
                start_ip_str = row[0].strip()
                end_ip_str = row[1].strip()
                asn = row[2].strip()
                org_name = row[3].strip()

                try:
                    # Convert string representations of IPs to integers
                    start_ip_int = int(start_ip_str)
                    end_ip_int = int(end_ip_str)

                    # Convert the integer range to a list of CIDRs
                    cidr_list = convert_int_range_to_cidr(start_ip_int, end_ip_int)

                    # Write each generated CIDR as a new row in the output file
                    if cidr_list:
                        for cidr_network in cidr_list:
                            # Ensure data being written doesn't contain stray \r
                            writer.writerow([
                                cidr_network.strip(),
                                asn.strip(),
                                org_name.strip()
                            ])
                            output_rows += 1
                    else:
                        # conversion function already printed an error or warning
                        errors += 1

                except ValueError:
                    print(f"Warning: Skipping line {line_num}. Could not convert IP range '{start_ip_str}' or '{end_ip_str}' to integer.", file=sys.stderr)
                    errors += 1
                    continue
                except Exception as e:
                     print(f"Warning: Skipping line {line_num}. Unexpected error processing row {row}: {e}", file=sys.stderr)
                     errors += 1
                     continue

                # Optional: Print progress periodically
                if processed_rows % 10000 == 0:
                    print(f"Processed {processed_rows} input lines...")

        print("-" * 30)
        print(f"Conversion finished.")
        print(f"Total input lines processed: {processed_rows}")
        print(f"Total output CIDR rows written: {output_rows}")
        print(f"Lines skipped due to errors/warnings: {errors}")
        print("-" * 30)

    except FileNotFoundError:
        print(f"Error: Input file '{input_filename}' not found.", file=sys.stderr)
        sys.exit(1)
    except IOError as e:
        print(f"Error: Could not read '{input_filename}' or write to '{output_filename}'. Check permissions. Details: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"An unexpected error occurred during file processing: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    # Setup command-line argument parsing
    parser = argparse.ArgumentParser(
        description="Convert a CSV file with integer IP ranges (no header) to CIDR notation (with header and Unix line endings).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument(
        "input_file",
        help="Path to the input CSV file (integer IP ranges, no header)."
    )
    parser.add_argument(
        "output_file",
        help="Path for the output CSV file (CIDR notation, with header, Unix endings)."
    )

    # Parse arguments provided by the user
    args = parser.parse_args()

    # Run the main processing function
    process_csv(args.input_file, args.output_file)
