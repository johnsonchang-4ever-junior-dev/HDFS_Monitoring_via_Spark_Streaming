# Course Work Overview

This repository contains coursework for **Big Data Processing** completed in **2025**.

---

## Learning Objectives

### Concepts

- Real-time stream processing with Apache Spark Streaming
- HDFS monitoring and file-based data ingestion
- Word co-occurrence analysis and frequency counting
- Stateful stream processing with accumulation over time
- Big data batch interval optimization and performance tuning

### Technical Skills

- Scala programming for distributed systems
- Apache Spark Streaming API implementation
- HDFS integration and file system operations
- State management with updateStateByKey operations
- JAR packaging and Spark cluster deployment

## Future Applications

The skills and knowledge demonstrated in this coursework provide a strong foundation for:

- Real-time analytics and monitoring systems in enterprise environments
- Social media sentiment analysis and text processing pipelines
- IoT data streaming and edge computing applications
- Financial fraud detection and real-time risk assessment
- Log analysis and system monitoring in distributed architectures

---

## Assignments

### Assignment 3: HDFS Monitoring via Spark Streaming

**Weight:** 25 marks  
**Focus:** Real-time stream processing and text analysis

#### Learning Outcomes

- **CLO 1:** Model and implement efficient big data solutions
- **CLO 2:** Analyse methods/algorithms with respect to time & space requirements
- **CLO 4:** Explain Big Data fundamentals and challenges
- **CLO 5:** Apply non-relational databases and techniques for large-scale data
- **CLO 6:** Apply architectures and platforms such as Hadoop, MapReduce, and Spark

#### Summary

- **Task 1 (5 marks):** Implemented real-time word frequency counting with 3-second batch intervals, processing text files as they arrive in HDFS directories
- **Task 2 (10 marks):** Developed co-occurrence frequency analysis to identify word pairs within the same line, handling duplicate occurrences and implementing proper word filtering rules
- **Task 3 (10 marks):** Created stateful stream processing using updateStateByKey to accumulate co-occurrence counts over time, with different output behaviors for UG/PG requirements

---

## Technical Stack

### Languages

- **Scala** - Primary language for Spark application development
- **Shell scripting** - For deployment and automation

### Big Data Frameworks

- **Apache Spark** - Core distributed computing framework
- **Spark Streaming** - Real-time stream processing engine
- **Hadoop HDFS** - Distributed file system for data storage

### Development Tools

- **IntelliJ IDEA** - Scala development environment
- **SBT/Maven** - Build automation and dependency management
- **Git** - Version control and collaboration
- **VS Code** - Code editing and documentation

### Deployment Technologies

- **YARN** - Resource management and job scheduling
- **Spark Submit** - Application deployment to cluster environments

---

## Applications

- **Real-time Text Analysis:** Processing streaming text data for word frequency and co-occurrence patterns, applicable to social media monitoring, document analysis, and content recommendation systems
- **HDFS File Monitoring:** Automated processing of files as they arrive in distributed storage, useful for log processing, data ingestion pipelines, and batch-to-stream processing bridges
- **Stateful Stream Processing:** Maintaining running totals and aggregations across streaming data, essential for real-time dashboards, alerting systems, and continuous analytics

---

## Repository Structure

```
HDFS_Monitoring_via_Spark_Streaming/
├── README.md                                   # This documentation
├── a3.scala                                   # Main Spark Streaming application
├── A3jmp/
│   ├── a3.jar                                # Compiled JAR for deployment
│   ├── input1.txt                            # Test input data
│   └── input2.txt                            # Test input data
├── Task_test_output/
│   ├── Task1_2_test/                         # Expected output screenshots for Tasks 1 & 2
│   └── Task3_test/                           # Expected output screenshots for Task 3
├── 2025BDP_A3.pdf                            # Assignment specification
└── HDFS Monitoring via Spark Streaming.pdf   # Additional documentation
```

---

## How to Run the Program

### Step-by-Step Execution Guide

#### 1. Prepare Input Data in HDFS

```bash
# Create input directory in HDFS
hdfs dfs -mkdir -p /input

# Upload test input files to HDFS
hdfs dfs -put A3jmp/input1.txt /input/
hdfs dfs -put A3jmp/input2.txt /input/

# Verify files are uploaded
hdfs dfs -ls /input
```

#### 2. Create Output Directory

```bash
# Create output directory in HDFS
hdfs dfs -mkdir -p /output
```

#### 3. Execute the Spark Streaming Application

```bash
# Run the compiled JAR file
spark-submit --class streaming.a3 --master yarn --deploy-mode client A3jmp/a3.jar hdfs:///input hdfs:///output
```

#### 4. Monitor Real-time Processing

The application will:

- Monitor `/input` directory every 3 seconds
- Process new files automatically as they arrive
- Generate output files with sequence numbers (task1-001, task2-001, task3-001, etc.)

#### 5. View Results

```bash
# Check output directory structure
hdfs dfs -ls /output

# View Task 1 results (word frequency)
hdfs dfs -cat /output/task1-001/part-*

# View Task 2 results (co-occurrence frequency)
hdfs dfs -cat /output/task2-001/part-*

# View Task 3 results (accumulated co-occurrence)
hdfs dfs -cat /output/task3-001/part-*
```

### Expected Output Examples

#### Sample Input Data:

- **input1.txt:** `"I*** like pig latin too2 I don't like hive too."`
- **input2.txt:** `"Spark is amazing and powerful tool123 for big data processing"`

#### Expected Processing Results:

**Task 1 - Word Frequency:** After filtering (alphabetic only, ≥3 chars):

```
(like,3)
(pig,1)
(latin,1)
(hive,1)
(too,1)
```

**Task 2 - Co-occurrence Frequency:** Word pairs from same line:

```
((like,pig),2)
((like,latin),2)
((like,hive),4)
((pig,like),2)
((pig,latin),1)
...
```

**Task 3 - Accumulated Co-occurrence:** Running totals across all batches using updateStateByKey

### Verification

Reference outputs and screenshots can be found in:

- `Task_test_output/Task1_2_test/` - Contains expected output screenshots for Tasks 1 & 2
- `Task_test_output/Task3_test/` - Contains expected output screenshots for Task 3

---

## Key Technical Achievements

- **Stream Processing Mastery:** Implemented robust 3-second batch interval processing with proper error handling and empty RDD management
- **Advanced Text Processing:** Developed sophisticated word filtering using alphabetic-only rules and minimum length requirements
- **Co-occurrence Analysis:** Built efficient algorithms to identify and count word pair relationships within text lines
- **State Management:** Successfully implemented updateStateByKey for maintaining running totals across streaming batches
- **Production Deployment:** Created deployment-ready JAR with proper package structure for YARN cluster execution
- **Performance Optimization:** Used broadcast variables for efficient distributed processing of filtering rules

---

## Command Line Execution

```bash
spark-submit --class streaming.a3 --master yarn --deploy-mode client a3.jar hdfs:///input hdfs:///output
```

This demonstrates proficiency in:

- Spark application packaging and deployment
- HDFS path handling and distributed storage operations
- YARN cluster resource management and job submission
