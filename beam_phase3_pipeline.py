import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import json
import time


class AddProcessingMetadata(beam.DoFn):
    def process(self, element):
        element["processed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        element["status"] = "processed"
        yield element


def run():
    options = PipelineOptions(
        runner="DirectRunner"
    )

    input_data = [
        {"id": 1, "category": "sensor", "value": 42},
        {"id": 2, "category": "sensor", "value": 78},
        {"id": 3, "category": "log", "value": 15},
        {"id": 4, "category": "sensor", "value": 91},
        {"id": 5, "category": "log", "value": 33}
    ]

    with beam.Pipeline(options=options) as pipeline:
        (
            pipeline
            | "Create Input Data" >> beam.Create(input_data)
            | "Filter Sensor Records" >> beam.Filter(
                lambda record: record["category"] == "sensor"
            )
            | "Transform Values" >> beam.Map(
                lambda record: {
                    "id": record["id"],
                    "category": record["category"],
                    "original_value": record["value"],
                    "normalized_value": record["value"] / 100
                }
            )
            | "Add Processing Metadata" >> beam.ParDo(AddProcessingMetadata())
            | "Format Output" >> beam.Map(lambda record: json.dumps(record))
            | "Print Results" >> beam.Map(print)
        )


if __name__ == "__main__":
    run()
