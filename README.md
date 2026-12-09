# TP07 – Practical Data Processing with Apache Hadoop MapReduce

## 1. Project Overview

This project implements distributed batch processing using
Apache Hadoop MapReduce and Python Hadoop Streaming.

The project analyzes synthetic smart-campus event data and
demonstrates WordCount, department aggregation, event-type
counting, late check-in detection, and MapReduce optimization.

## 2. Environment

- Operating System: Ubuntu (WSL2)
- Apache Hadoop: 3.5.0
- Java: OpenJDK 17.0.21.1
- Python: 3.14.4
- Processing: Hadoop Streaming
- Storage: HDFS
- Resource Management: YARN

Streaming JAR:

/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar

## 3. Project Structure

tp07-hadoop-mapreduce/
├── data/
│   ├── campus_events.csv
│   ├── campus_events_large.csv
│   └── wordcount.txt
├── src/
│   ├── wc_mapper.py
│   ├── wc_reducer.py
│   ├── campus_mapper.py
│   ├── campus_reducer.py
│   ├── department_mapper.py
│   ├── department_combiner.py
│   ├── identity_reducer.py
│   └── late_checkins_mapper.py
├── output/
├── screenshots/
├── README.md
└── report.md

## 4. Prerequisites

- Hadoop 3.x installed and configured.
- HDFS and YARN services running.
- Java installed.
- Python 3 available.
- Hadoop Streaming JAR available.

## 5. HDFS Setup

Create the input directory:

    hdfs dfs -mkdir -p /user/$USER/tp07/input

Upload datasets:

    hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
    hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/input/

Inspect files:

    hdfs dfs -ls /user/$USER/tp07/input

## 6. WordCount

Execute:

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/wc_mapper.py,src/wc_reducer.py \
    -mapper "python3 wc_mapper.py" \
    -reducer "python3 wc_reducer.py" \
    -input /user/$USER/tp07/input/wordcount.txt \
    -output /user/$USER/tp07/wordcount-output

Inspect results:

    hdfs dfs -cat /user/$USER/tp07/wordcount-output/part-*

## 7. Campus Analytics

### Objective A – Check-ins by Department

The mapper filters check-in events and emits department/count
pairs. The reducer calculates the total for each department.

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/department_mapper.py,src/campus_reducer.py \
    -mapper "python3 department_mapper.py" \
    -reducer "python3 campus_reducer.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/department-counts

### Objective B – Events by Type

Set OBJECTIVE = "B" in src/campus_mapper.py before execution.

After completing Objective B, restore OBJECTIVE = "A"
if you want to preserve the original Objective A configuration.

Use the same reducer:

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/campus_mapper.py,src/campus_reducer.py \
    -mapper "python3 campus_mapper.py" \
    -reducer "python3 campus_reducer.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/event-type-counts

### Objective C – Late Check-ins

The mapper identifies check-in events strictly later than
08:15:00 UTC. The identity reducer preserves the records.

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/late_checkins_mapper.py,src/identity_reducer.py \
    -mapper "python3 late_checkins_mapper.py" \
    -reducer "python3 identity_reducer.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/late-checkins

## 8. Optimization Experiments

### Experiment A – Two Reducers

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -D mapreduce.job.reduces=2 \
    -files src/department_mapper.py,src/campus_reducer.py \
    -mapper "python3 department_mapper.py" \
    -reducer "python3 campus_reducer.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/department-counts-r2-correct

### Experiment B – Combiner

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/department_mapper.py,src/department_combiner.py,src/campus_reducer.py \
    -mapper "python3 department_mapper.py" \
    -combiner "python3 department_combiner.py" \
    -reducer "python3 campus_reducer.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/department-counts-combiner

### Experiment C – Map-only

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -D mapreduce.job.reduces=0 \
    -files src/late_checkins_mapper.py \
    -mapper "python3 late_checkins_mapper.py" \
    -input /user/$USER/tp07/input/campus_events.csv \
    -output /user/$USER/tp07/late-checkins-map-only

### Experiment D – Large Dataset

The large synthetic dataset contains 10,000 data records.

Generate the large synthetic dataset locally.

The original 12 campus records are repeated cyclically
until exactly 10,000 data records are produced.
The CSV header is written only once.

```python
from pathlib import Path
from itertools import cycle, islice

source = Path("data/campus_events.csv")
lines = source.read_text(encoding="utf-8").splitlines()

header = lines[0]
rows = lines[1:]

generated = [header] + list(islice(cycle(rows), 10000))

Path("data/campus_events_large.csv").write_text(
    "\n".join(generated) + "\n",
    encoding="utf-8"
)
```

Run this Python code from the project root directory.

Repeated event IDs are intentional for this synthetic
scalability experiment.

Create the HDFS input directory and upload the dataset:

    hdfs dfs -mkdir -p /user/$USER/tp07/large-input
    hdfs dfs -put -f data/campus_events_large.csv /user/$USER/tp07/large-input/

Verify the uploaded file:

    hdfs dfs -ls /user/$USER/tp07/large-input

Execute the MapReduce job:

    hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
    -files src/department_mapper.py,src/campus_reducer.py \
    -mapper "python3 department_mapper.py" \
    -reducer "python3 campus_reducer.py" \
    -input /user/$USER/tp07/large-input/campus_events_large.csv \
    -output /user/$USER/tp07/department-counts-large

## 9. Monitoring

List applications:

    yarn application -list

Inspect an application:

    yarn application -status APPLICATION_ID

Inspect HDFS:

    hdfs dfs -ls /user/$USER/tp07

View output:

    hdfs dfs -cat /user/$USER/tp07/department-counts/part-*

YARN ResourceManager:

    http://localhost:8088

## 10. Results

The verified large-dataset result was:

- Computer Science: 2500
- Mathematics: 2500
- Physics: 2500

Large dataset execution:
- Input records: 10001 including the header.
- Map tasks: 2.
- Map output records: 7500.
- Reduce tasks: 1.
- Reduce output records: 3.
- Job History elapsed time: 14 seconds.
- Final job status: SUCCEEDED.

## 11. Screenshots and Report

The screenshots/ directory contains execution evidence,
HDFS outputs, optimization experiments, and YARN monitoring.

See report.md for the technical discussion and answers
to the twelve report questions.

## 12. Important Notes

- Hadoop does not overwrite existing output directories.
- Use a new output path for each experiment.
- A combiner is an optimization and is not guaranteed to run.
- Two reducers may create separate part files.
- The generated large dataset is retained locally for the
  scaling experiment and should not be uploaded if excluded
  by the submission rule.
- Do not format an existing NameNode as a cleanup operation.
