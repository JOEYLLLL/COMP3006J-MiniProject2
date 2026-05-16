# Smart Campus IoT Log Analytics

Mini-Project 2 implementation for analyzing smart-campus IoT logs with a
cloud-storage step, Hadoop-Streaming-compatible MapReduce jobs, a Ray extension,
and an independent validation script.

The dataset used by this project is `data/iot_logs.csv`. It contains 50,000 IoT
log records copied from the provided course dataset.

## Project Structure

```text
data/                         Input dataset and dataset note
mapreduce/                    Mapper/reducer scripts and a local runner
outputs/                      Generated Hadoop, local MapReduce, Ray, and validation outputs
ray/                          Ray abnormal-device detection implementation
validation/                   Independent reference validation script
```

## Environment

The current outputs were produced on:

- Windows 11
- Python 3.12
- Ray 2.55.1 in local mode
- Docker Desktop with Apache Hadoop 3.4.2 for Hadoop Streaming evidence

Create the Python environment:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Dataset And Object Storage

The project input file is:

```text
data/iot_logs.csv
```

As required by the workflow, the dataset has been uploaded to Amazon S3. The
upload target used for this project is:

```text
s3://course-project-bucket-20260514-a7m4/comp3006j-mini-project-2/iot_logs.csv
```

Object-storage details:

- Cloud service: Amazon S3
- Bucket: `course-project-bucket-20260514-a7m4`
- Folder / prefix: `comp3006j-mini-project-2/`
- Uploaded object: `iot_logs.csv`
- Full object path: `s3://course-project-bucket-20260514-a7m4/comp3006j-mini-project-2/iot_logs.csv`

The upload was completed through the AWS S3 interface, and the evidence shows
that one file (`iot_logs.csv`, about 3.4 MB) was uploaded successfully.

## MapReduce Baseline

The MapReduce baseline contains three Hadoop-Streaming-compatible jobs:

```text
sensor_count_mapper.py / sensor_count_reducer.py
warning_error_by_building_mapper.py / warning_error_by_building_reducer.py
top_devices_mapper.py / top_devices_reducer.py
```

These jobs calculate:

- Event count by sensor type
- WARNING/ERROR event count by building
- Top 10 most active devices

The final Hadoop Streaming evidence is stored in:

```text
outputs/sensor_count.txt
outputs/warning_error_by_building.txt
outputs/top10_devices.txt
```

When running `top_devices_reducer.py` in Hadoop Streaming, use one reducer so the
top 10 result is global rather than partition-local.

## Local MapReduce Check

A local runner is included to simulate the Hadoop Streaming map, shuffle/sort,
and reduce pipeline on Windows:

```powershell
.\.venv\Scripts\python.exe mapreduce\local_mapreduce_runner.py --input data\iot_logs.csv --output-dir outputs
```

It generates:

```text
outputs/mapreduce_sensor_counts.tsv
outputs/mapreduce_warning_error_by_building.tsv
outputs/mapreduce_top_devices.tsv
outputs/mapreduce_runtime_summary.json
```

The current local run processed 50,000 rows.

## Ray Extension

The Ray extension detects abnormal devices by merging per-device facts across
parallel partitions. A device is marked abnormal when it has low battery,
repeated ERROR statuses, or repeated high temperature readings.

Run it with:

```powershell
.\.venv\Scripts\python.exe ray\abnormal_devices_ray.py --input data\iot_logs.csv --output outputs\ray_abnormal_devices.csv --summary outputs\ray_runtime_summary.json --chunk-size 5000
```

It generates:

```text
outputs/ray_abnormal_devices.csv
outputs/ray_runtime_summary.json
```

The current Ray run used 10 partitions of 5,000 rows and detected 226 abnormal
devices.

## Validation

The validation script independently recalculates the expected results from the
CSV dataset and compares them with the generated local MapReduce and Ray outputs.

```powershell
.\.venv\Scripts\python.exe validation\validate_outputs.py --input data\iot_logs.csv --output-dir outputs
```

A successful run prints:

```text
{
  "sensor_counts_match": true,
  "warning_error_by_building_match": true,
  "top_devices_match": true,
  "abnormal_devices_match": true
}
```

It also writes:

```text
outputs/validation_summary.txt
```

The current validation summary confirms that all generated outputs match the
sequential reference calculation. The Docker Hadoop output files were
cross-checked against the same local baseline outputs.
