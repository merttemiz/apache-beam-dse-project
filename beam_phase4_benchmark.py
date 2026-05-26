import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import time
import csv


def generate_data(size, include_invalid=False):
    data = []

    for i in range(size):
        record = {
            "id": i,
            "category": "sensor" if i % 2 == 0 else "log",
            "value": i % 100
        }
        data.append(record)

    if include_invalid:
        data.append({"id": "invalid_record", "category": "sensor"})

    return data


def safe_transform(record):
    try:
        return {
            "id": record["id"],
            "category": record["category"],
            "original_value": record["value"],
            "normalized_value": record["value"] / 100,
            "status": "processed"
        }
    except Exception:
        return {
            "id": record.get("id", "unknown"),
            "status": "error"
        }


def run_pipeline(dataset_size, include_invalid=False):
    input_data = generate_data(dataset_size, include_invalid)
    options = PipelineOptions(runner="DirectRunner")

    start_time = time.time()

    with beam.Pipeline(options=options) as pipeline:
        (
            pipeline
            | "Create Input Data" >> beam.Create(input_data)
            | "Filter Sensor Records" >> beam.Filter(
                lambda record: record.get("category") == "sensor"
            )
            | "Transform Records Safely" >> beam.Map(safe_transform)
            | "Collect Output" >> beam.combiners.Count.Globally()
        )

    end_time = time.time()
    execution_time = end_time - start_time

    total_records = len(input_data)
    throughput = total_records / execution_time if execution_time > 0 else 0

    return {
        "dataset_size": dataset_size,
        "include_invalid": include_invalid,
        "total_records": total_records,
        "execution_time_seconds": round(execution_time, 4),
        "throughput_records_per_second": round(throughput, 2)
    }


def main():
    scenarios = [
        {"dataset_size": 100, "include_invalid": False},
        {"dataset_size": 1000, "include_invalid": False},
        {"dataset_size": 10000, "include_invalid": False},
        {"dataset_size": 1000, "include_invalid": True}
    ]

    results = []

    for scenario in scenarios:
        print(f"Running scenario: {scenario}")
        result = run_pipeline(
            scenario["dataset_size"],
            scenario["include_invalid"]
        )
        print(result)
        results.append(result)

    with open("benchmark_results.csv", "w", newline="") as csvfile:
        fieldnames = [
            "dataset_size",
            "include_invalid",
            "total_records",
            "execution_time_seconds",
            "throughput_records_per_second"
        ]

        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print("Benchmark results saved to benchmark_results.csv")


if __name__ == "__main__":
    main()