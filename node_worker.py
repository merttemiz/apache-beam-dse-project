import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import argparse
import csv
import time


def generate_partition(start_id, end_id):
    data = []
    for i in range(start_id, end_id):
        data.append({
            "id": i,
            "category": "sensor" if i % 2 == 0 else "log",
            "value": i % 100
        })
    return data


def transform_record(record):
    return {
        "id": record["id"],
        "category": record["category"],
        "original_value": record["value"],
        "normalized_value": record["value"] / 100,
        "status": "processed"
    }


def run_node(node_name, start_id, end_id):
    input_data = generate_partition(start_id, end_id)
    options = PipelineOptions(runner="DirectRunner")

    start_time = time.time()

    with beam.Pipeline(options=options) as pipeline:
        count_result = (
            pipeline
            | f"{node_name} - Create Data" >> beam.Create(input_data)
            | f"{node_name} - Filter Sensor Records" >> beam.Filter(
                lambda record: record["category"] == "sensor"
            )
            | f"{node_name} - Transform Records" >> beam.Map(transform_record)
            | f"{node_name} - Count Processed Records" >> beam.combiners.Count.Globally()
        )

    end_time = time.time()
    execution_time = round(end_time - start_time, 4)
    total_records = end_id - start_id
    processed_records = len([r for r in input_data if r["category"] == "sensor"])
    throughput = round(total_records / execution_time, 2)

    output_file = f"{node_name}_results.csv"

    with open(output_file, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow([
            "node_name",
            "start_id",
            "end_id",
            "total_records",
            "processed_sensor_records",
            "execution_time_seconds",
            "throughput_records_per_second"
        ])
        writer.writerow([
            node_name,
            start_id,
            end_id,
            total_records,
            processed_records,
            execution_time,
            throughput
        ])

    print(f"Node: {node_name}")
    print(f"Processed partition: {start_id} to {end_id}")
    print(f"Total records: {total_records}")
    print(f"Processed sensor records: {processed_records}")
    print(f"Execution time: {execution_time} seconds")
    print(f"Throughput: {throughput} records/second")
    print(f"Results saved to {output_file}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-name", required=True)
    parser.add_argument("--start-id", type=int, required=True)
    parser.add_argument("--end-id", type=int, required=True)

    args = parser.parse_args()

    run_node(args.node_name, args.start_id, args.end_id)