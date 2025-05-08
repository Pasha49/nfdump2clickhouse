#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import ipaddress
import argparse
import sys

def convert_int_range_to_cidr(start_ip_int, end_ip_int):
    """
    Converts an integer IP range to a list of CIDR network strings.
    (Reused function from previous script)
    """
    try:
        start_ip = ipaddress.ip_address(start_ip_int)
        end_ip = ipaddress.ip_address(end_ip_int)
        if start_ip > end_ip:
            return []
        cidr_networks = list(ipaddress.summarize_address_range(start_ip, end_ip))
        return [str(net) for net in cidr_networks]
    except ValueError as e:
        print(f"Error converting integer range {start_ip_int}-{end_ip_int} to IP addresses: {e}", file=sys.stderr)
        return []
    except Exception as e:
        print(f"An unexpected error occurred during CIDR conversion for {start_ip_int}-{end_ip_int}: {e}", file=sys.stderr)
        return []

def process_country_csv(input_filename, output_filename):
    """
    Reads the input country CSV (int range, country_code), converts IP ranges to CIDR,
    and writes to the output CSV with header and Unix line endings.
    """
    print(f"Starting country CSV conversion from '{input_filename}' to '{output_filename}'...")
    processed_rows = 0
    output_rows = 0
    errors = 0

    try:
        with open(input_filename, 'r', newline='', encoding='utf-8') as infile, \
             open(output_filename, 'w', newline='', encoding='utf-8') as outfile:

            reader = csv.reader(infile)
            writer = csv.writer(
                outfile,
                quoting=csv.QUOTE_MINIMAL,
                lineterminator='\n' # Ensure Unix line endings
            )

            # --- Write Header Row ---
            header = ['network', 'country_code']
            writer.writerow(header)
            print("Output header written: network,country_code")

            # --- Process Data Rows ---
            for i, row in enumerate(reader):
                processed_rows += 1
                line_num = i + 1

                # Expecting 3 columns: start_int, end_int, country_code
                if len(row) < 3:
                    print(f"Warning: Skipping line {line_num}. Expected at least 3 columns, found {len(row)}: {row}", file=sys.stderr)
                    errors += 1
                    continue

                start_ip_str = row[0].strip()
                end_ip_str = row[1].strip()
                country_code = row[2].strip().upper() # Standardize country code to uppercase

                # Basic validation for country code format (optional)
                if not (len(country_code) == 2 and country_code.isalpha()):
                     print(f"Warning: Skipping line {line_num}. Invalid country code format found: '{country_code}'", file=sys.stderr)
                     errors += 1
                     continue

                try:
                    start_ip_int = int(start_ip_str)
                    end_ip_int = int(end_ip_str)

                    cidr_list = convert_int_range_to_cidr(start_ip_int, end_ip_int)

                    if cidr_list:
                        for cidr_network in cidr_list:
                            writer.writerow([cidr_network.strip(), country_code])
                            output_rows += 1
                    else:
                        # conversion function might have printed an error
                        errors += 1

                except ValueError:
                    print(f"Warning: Skipping line {line_num}. Could not convert IP range '{start_ip_str}' or '{end_ip_str}' to integer.", file=sys.stderr)
                    errors += 1
                    continue
                except Exception as e:
                     print(f"Warning: Skipping line {line_num}. Unexpected error processing row {row}: {e}", file=sys.stderr)
                     errors += 1
                     continue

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
    parser = argparse.ArgumentParser(
        description="Convert a CSV file with integer IP ranges and country codes to CIDR notation.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    parser.add_argument(
        "input_file",
        help="Path to the input CSV file (int_start, int_end, country_code)."
    )
    parser.add_argument(
        "output_file",
        help="Path for the output CSV file (network_cidr, country_code)."
    )
    args = parser.parse_args()
    process_country_csv(args.input_file, args.output_file)
