import glob
import datetime

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds

import orjson

def json_to_parquet():
    for json_file in glob.glob('./raw/*.json'):
        print(f"Processing {json_file}")
        with open(json_file, 'rb') as f:  # Note: 'rb' for orjson
            try:
                data = orjson.loads(f.read())
                timestamp = data['timestamp']
                # timestamp = normalize_timestamp(data['timestamp'])

                # Create records for each measurement
                records = []
                for measurement in data['data']:
                    records.append({
                        "timestamp": timestamp,
                        "probe_id": measurement['probe_id'],
                        "probe_asn": measurement['probe_asn'],
                        "target_asn": measurement['target_asn'],
                        "region_code": measurement['region_code'],
                        "protocol": measurement['protocol'],
                        "connection_type": measurement['connection_type'],
                        "target_location": measurement['target_location'],
                        "failure": measurement['failure'],
                        "success": measurement['success']
                    })

                # Create Arrow table from all records in this file
                table = pa.Table.from_pylist(records)
                output_path = f"./parquet/{Path(json_file).stem}.parquet"
                pq.write_table(table, output_path)

            except Exception as exc:
                print(f"Error processing {json_file}: {exc}")
                continue

def load_and_sort_parquet():
    # Load all parquet files as a dataset
    dataset = ds.dataset('./parquet', format='parquet')

    # Convert to table and sort by timestamp
    table = dataset.to_table()
    sorted_table = table.sort_by('timestamp')

    return sorted_table

def main():
    # Ensure parquet output directory exists
    Path("./parquet").mkdir(exist_ok=True)
    json_to_parquet()

    # Then load and sort
    sorted_table = load_and_sort_parquet()

    # Write as parquet
    output_path = Path('dpidetector-2024.parquet')
    pq.write_table(sorted_table, str(output_path))
    print(f"Saved parquet file to: {output_path.absolute()}")
    print(f"Total rows: {len(sorted_table)}")

if __name__ == "__main__":
    main()
