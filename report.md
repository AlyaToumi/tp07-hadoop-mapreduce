# TP07 – Technical Report
## Practical Data Processing with Apache Hadoop MapReduce

**University:** University of Eloued  
**Faculty:** Exact Sciences  
**Department:** Computer Science  
**Level:** Second-Year Master – AI & Data Science  
**Academic Year:** 2026/2027  
**Module:** Big Data Analytics  

---

# 1. Introduction

This practical work explores distributed batch processing using Apache Hadoop MapReduce and Python Hadoop Streaming.

The project uses synthetic smart-campus event records to implement WordCount, department-based attendance aggregation, event-type counting, and late check-in identification.

It also investigates MapReduce optimization techniques, including multiple reducers, combiners, map-only execution, and large-scale input processing.

# 2. Experimental Environment

| Component | Configuration |
|---|---|
| Operating System | Ubuntu on WSL2 |
| Hadoop | 3.5.0 |
| Java | OpenJDK 17.0.21.1 |
| Python | 3.14.4 |
| Storage | HDFS |
| Resource Manager | YARN |
| Processing | Hadoop Streaming |



### Screenshot 01 – HDFS Input Dataset

![Screenshot 01 – HDFS Input Dataset](<screenshots/01_hdfs_input.png>)

# 3. Implementation and Results

## 3.1 WordCount

The WordCount application consists of two Python scripts.

- Mapper: converts words to lowercase and emits (word, 1).
- Reducer: groups identical words and calculates their total frequency.

The mapper and reducer communicate through standard input and standard output.

The expected logical output follows the reference dataset, including:

- data: 4
- hadoop: 2
- mapreduce: 2
- in: 2
- Other distinct words: 1 occurrence each.



### Screenshot 02 – WordCount Execution and Output

![Screenshot 02 – WordCount Execution and Output](<screenshots/02_wordcount_output.png>)

## 3.2 Campus Event Analytics

### Objective A – Check-ins by Department

The department mapper filters records whose event_type is check-in.

The reducer calculates the total number of check-in records per department.

Actual output:

| Department | Check-ins |
|---|---:|
| Computer Science | 3 |
| Mathematics | 3 |
| Physics | 3 |
| **Total** | **9** |

Note: The practical's expected Mathematics count is 2. However, the supplied CSV contains three Mathematics check-in records. Therefore, the actual verified result is 3.



### Screenshot 03 – Objective A – Department Counts

![Screenshot 03 – Objective A – Department Counts](<screenshots/03_department_counts_Objective A.png>)

### Objective B – Events by Type

The mapper emits every valid event using event_type as the key.

Actual output:

| Event Type | Count |
|---|---:|
| check-in | 9 |
| library-entry | 1 |
| open-course | 2 |
| **Total** | **12** |



### Screenshot 04 – Objective B – Event Type Counts

![Screenshot 04 – Objective B – Event Type Counts](<screenshots/04_event_type_counts_Objective B.png>)

### Objective C – Late Check-ins

The mapper parses ISO 8601 timestamps and identifies check-in records strictly later than 08:15:00 UTC.

Actual output:

| Student ID | Department | Timestamp |
|---|---|---|
| S204 | Mathematics | 08:20:00 UTC |
| S204 | Mathematics | 08:30:00 UTC |
| S204 | Mathematics | 08:40:00 UTC |
| S411 | Computer Science | 08:22:00 UTC |

A record exactly at 08:15:00 UTC is not considered late.

Total identified records: 4.



### Screenshot 05 – Objective C – Late Check-ins

![Screenshot 05 – Objective C – Late Check-ins](<screenshots/05_hadoop_result _objective_C.png>)

# 4. MapReduce Optimization Experiments

## 4.1 Experiment A – One Reducer vs. Two Reducers

The department aggregation was executed using the default single reducer and then using:

-D mapreduce.job.reduces=2

The two-reducer execution produced:

**part-00000**
- Computer Science: 3
- Physics: 3

**part-00001**
- Mathematics: 3

Both reducers completed successfully.

The combined logical result remained identical to the single-reducer result.

The experiment demonstrates that Hadoop partitions intermediate keys among reducers. The number and distribution of records in individual part files may differ.

Two reducers do not necessarily improve execution time for a small dataset because task initialization and shuffle overhead can dominate.



### Screenshot 06 – Two Reducers – Verified Output

![Screenshot 06 – Two Reducers – Verified Output](<screenshots/06_two_reducers_verified_output.png>)

## 4.2 Experiment B – Combiner

A combiner was introduced to perform local aggregation before the shuffle phase.

Actual Hadoop counters:

| Counter | Value |
|---|---:|
| Map output records | 9 |
| Combine input records | 9 |
| Combine output records | 6 |
| Reduce input records | 6 |
| Reduce output records | 3 |

The combiner reduced the records transferred to the reducer from 9 to 6.

The final result remained:

- Computer Science: 3
- Mathematics: 3
- Physics: 3

Summation is associative and commutative, making it suitable for this combiner.

A combiner is an optional optimization and Hadoop does not guarantee that it will execute.



### Screenshot 07 – Combiner Execution and Output

![Screenshot 07 – Combiner Execution and Output](<screenshots/07_combiner_execution_and_output.png>)

## 4.3 Experiment C – Map-only Job

The late-check-in mapper was executed with:

-D mapreduce.job.reduces=0

Observed counters:

| Counter | Value |
|---|---:|
| Map tasks | 2 |
| Map output records | 4 |
| Reduce tasks | 0 |
| Reduce processing time | 0 |

The four late-check-in records were written directly from the map phase.

No reducer-side grouping or aggregation was performed.



### Screenshot 08 – Map-only Execution

![Screenshot 08 – Map-only Execution](<screenshots/08_map_only.png>)

## 4.4 Experiment D – Large Dataset

A larger synthetic dataset containing 10,000 data records was generated and uploaded to HDFS.

Actual execution counters:

| Metric | Result |
|---|---:|
| Input records | 10,001 |
| Map tasks | 2 |
| Map output records | 7,500 |
| Reducer tasks | 1 |
| Reduce output records | 3 |
| Job History elapsed time | 14 seconds |
| Final status | SUCCEEDED |

Final output:

| Department | Check-in Count |
|---|---:|
| Computer Science | 2,500 |
| Mathematics | 2,500 |
| Physics | 2,500 |
| **Total** | **7,500** |

The results confirm that the aggregation works correctly on the larger dataset.

The execution time is an observation from this environment, not proof of a general performance improvement. Hardware resources, HDFS block size, input splits, and task overhead influence execution time.



### Screenshot 09 – Large Dataset Execution

![Screenshot 09 – Large Dataset Execution](<screenshots/09_large_dataset.png>)



## 4.5 Comparative Results Table

The following table summarizes the successful experiments.

Runtime is measured consistently using YARN application
finish time minus application start time.

Mapper and reducer counts are obtained from Job History.

| Experiment | Input Size | Mappers | Reducers | Runtime (s) | Observations |
|---|---|---:|---:|---:|---|
| WordCount | 184 B | 2 | 1 | 19.794 | 27 words and 21 distinct keys |
| Objective A | 668 B | 2 | 1 | 22.216 | 9 check-ins across 3 departments |
| Objective B | 668 B | 2 | 1 | 24.461 | 12 events across 3 event types |
| Objective C | 668 B | 2 | 1 | 20.224 | 4 late check-ins |
| Two Reducers | 668 B | 2 | 2 | 24.647 | Same totals in two part files |
| Combiner | 668 B | 2 | 1 | 22.130 | Intermediate records reduced from 9 to 6 |
| Map-only | 668 B | 2 | 0 | 16.411 | 4 late check-ins without reducers |
| Large Dataset | 510.3 KiB | 2 | 1 | 22.113 | 10000 data records; 7500 check-ins |

### Comparative Analysis

The two-reducer experiment preserved the same logical
aggregation as the single-reducer experiment.

The combiner reduced intermediate records from 9 to 6,
while preserving the final department counts.

The map-only job recorded the shortest application runtime.

The large dataset contained 10,000 data records,
or 10,001 input lines including the header.

Its YARN application runtime was 22.113 seconds,
whereas Job History displayed a job elapsed time
of approximately 14 seconds. These are different
measurement scopes.

Application 0005 was excluded from this comparison
because it used the incorrect mapper for the
two-reducer department aggregation experiment.

These observations represent individual executions
in the local experimental environment and do not
establish general performance guarantees.

# 5. Answers to the Report Questions

## Question 1 – Explain the difference between HDFS, YARN, and MapReduce.

HDFS is Hadoop's distributed storage system. It stores files across DataNodes while the NameNode manages filesystem metadata.

YARN manages cluster resources and schedules applications and containers.

MapReduce is the distributed processing model responsible for executing computation through Mapper and Reducer tasks.

In summary:
- HDFS stores the data.
- YARN manages resources.
- MapReduce processes the data.

## Question 2 – Describe the complete data flow from an HDFS input file to the final output.

1. The input file is uploaded to HDFS.
2. InputFormat divides the input into logical splits.
3. RecordReader converts records into input key-value pairs.
4. Mapper processes each record and generates intermediate key-value pairs.
5. Partitioner determines which reducer receives each key.
6. Shuffle and Sort transfer, group, and sort intermediate data.
7. Reducer processes grouped values.
8. OutputFormat writes the final results to HDFS.

## Question 3 – What are the input key and value types received by the Streaming mapper? What intermediate pairs does WordCount emit?

With the default TextInputFormat, the mapper receives:

- Input key: LongWritable, representing the byte offset.
- Input value: Text, representing the input line.

Hadoop Streaming passes the input record text to the Python mapper through standard input by default.

The WordCount mapper emits:

(word, 1)

For example:

hadoop  ->  1
mapreduce  ->  1
hadoop  ->  1

The reducer groups identical words and calculates their total frequencies.

## Question 4 – Explain Shuffle and Sort. Why must all values for the same key reach the same reducer?

Shuffle transfers intermediate mapper output to reducers.

Sort groups and orders records by key.

All values associated with a particular key must reach the same reducer so that the reducer can calculate the complete aggregation for that key.

Otherwise, the final result may be split across reducers and become incorrect.

## Question 5 – What is the role of a partitioner?

A partitioner determines which reducer receives each intermediate key.

For example, with two reducers, Hadoop distributes keys between two partitions.

A custom partitioner must consistently send identical keys to the same reducer.

If identical keys are sent to different reducers, their values may be aggregated separately, producing incorrect global totals.

## Question 6 – Why can a combiner reduce network traffic? Under what mathematical conditions is it safe?

A combiner performs local aggregation on mapper output before the shuffle phase.

This reduces the amount of intermediate data transferred across the network.

A combiner is safe for operations that can be correctly applied repeatedly and partially, particularly associative and commutative operations such as integer summation.

For example:

1 + 1 + 1 = 3

The local sum can be transferred instead of three separate records.

For averages, the correct intermediate representation is sum and count, not an average of local averages.

## Question 7 – Compare one reducer, two reducers, and a map-only job.

| Configuration | Observation |
|---|---|
| One reducer | All grouped keys are processed by one reducer. |
| Two reducers | Keys are partitioned between two reducers and two output files are generated. |
| Map-only | Mapper output is written without reducer-side aggregation. |

The two-reducer experiment produced two part files with identical combined logical results to the single-reducer execution.

The map-only experiment produced four late-check-in records and zero reducer tasks.

For small datasets, adding reducers does not necessarily improve performance.

## Question 8 – Why does Hadoop reject an output directory that already exists?

Hadoop normally refuses to overwrite an existing output directory because doing so could destroy previous results.

The user must select a new output path or explicitly remove the previous experiment's output directory before rerunning the job.

## Question 9 – How does the number of input splits relate to mapper tasks? Is one mapper always created for each file?

Each input split is normally processed by one Mapper task.

The number of mapper tasks therefore depends on the number of input splits, not simply the number of input files.

A large file may generate multiple splits, while a small file may generate only one.

Consequently, one mapper is not always created for each file.

In the large-dataset experiment, Hadoop launched two mapper tasks.

## Question 10 – Compare TP06 Spark Structured Streaming with TP07 Hadoop MapReduce.

| Aspect | TP06 – Spark Structured Streaming | TP07 – Hadoop MapReduce |
|---|---|---|
| Processing model | Continuous stream processing | Batch processing |
| Input source | Kafka | HDFS files |
| Latency | Near real-time | Job-based execution |
| Processing | DataFrame transformations and streaming operations | Mapper and Reducer |
| State and recovery | Checkpointing and streaming state | Task re-execution and job-level management |
| Main use case | Continuous event processing | Large historical dataset analysis |

Both technologies process distributed data, but they address different processing requirements.

## Question 11 – Which solution would you choose for continuous campus alerts and nightly historical analysis?

**(a) Continuous campus alerts:**

Spark Structured Streaming is more suitable because it processes continuously arriving events and supports near-real-time processing.

**(b) Nightly analysis of a very large historical dataset:**

Hadoop MapReduce is suitable because it processes large datasets stored in HDFS using distributed batch execution.

The choice depends on latency requirements and the nature of the workload.

## Question 12 – List two problems encountered, the evidence used to diagnose them, and the corrective actions.

### Problem 1 – Incorrect Hadoop Streaming JAR variable

**Symptom:** Hadoop displayed the usage message instead of submitting the job.

**Evidence:** The command using "$STREAMING_JAR" did not resolve to the Streaming JAR.

**Correction:** The exact installed JAR path was used:

/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar

The job subsequently completed successfully.

### Problem 2 – Incorrect mapper selection in the two-reducer experiment

**Symptom:** The first two-reducer execution returned event-type counts instead of department counts.

**Evidence:** The original campus_mapper.py was configured for Objective B.

**Correction:** A dedicated department_mapper.py was used with campus_reducer.py.

The corrected job generated two part files containing the expected department totals.

Additional troubleshooting involved correcting the output part-file naming pattern and accessing Job History through port 19888 when the initial localhost connection failed.

# 6. Task 5 – Job Monitoring and Troubleshooting

YARN was used to inspect the MapReduce application.

Verified application:

- Application ID: application_1796118832334_0009
- Application Type: MAPREDUCE
- User: alya
- State: FINISHED
- Final State: SUCCEEDED
- Progress: 100%
- Aggregate Resource Allocation: 77,914 MB-seconds and 45 vcore-seconds.

Job History confirmed:

- Two successful Map tasks.
- One successful Reduce task.
- No failed or killed task attempts.

The monitoring process used:

    yarn application -list

    yarn application -status application_1796118832334_0009

    hdfs dfs -ls /user/$USER/tp07

    hdfs dfs -cat /user/$USER/tp07/department-counts/part-*

The ResourceManager interface was accessed through port 8088, and Job History through port 19888.



### Screenshot 10 – YARN Job Overview

![Screenshot 10 – YARN Job Overview](<screenshots/10_job_overview.png>)


### Screenshot 11 – Task Execution Details

![Screenshot 11 – Task Execution Details](<screenshots/11_task_execution.png>)


### Screenshot 12 – Successful Map Tasks

![Screenshot 12 – Successful Map Tasks](<screenshots/12_map_tasks_success.png>)


### Screenshot 13 – Successful Reduce Tasks

![Screenshot 13 – Successful Reduce Tasks](<screenshots/13_reduce_tasks_success.png>)


### Screenshot 14 – YARN Application Status

![Screenshot 14 – YARN Application Status](<screenshots/task5_yarn_application_status.png>)

# 7. Conclusion

This practical work demonstrated the main components of Hadoop MapReduce using Python Streaming.

The implementation covered distributed storage, WordCount, campus analytics, timestamp filtering, reducer partitioning, combiners, map-only execution, and large-dataset processing.

The experiments confirmed that the same logical aggregation can be obtained with one or two reducers and with a combiner, while map-only execution is appropriate for record-level extraction without aggregation.

The large-dataset experiment successfully processed 10,000 synthetic records using two mapper tasks and one reducer.

Finally, YARN and Job History provided evidence of successful execution and helped monitor task completion and resource allocation.

The practical strengthened understanding of distributed batch processing and the differences between storage, resource management, and computation in the Hadoop ecosystem.
