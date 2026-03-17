IDS 568 Milestone 4 - Distributed Feature Engineering Pipeline

# Overview
This project implements a distributed feature engineering pipeline in PySpark using synthetic event data. The pipeline supports reproducible data generation, local baseline execution, and distributed-style multi-worker local execution for performance comparison.

# Files
- `generate_data.py`: synthetic parquet event data generator
- `pipeline.py`: distributed feature engineering job
- `make_plots.py`: generates runtime and memory plots
- `REPORT.md`: performance analysis and architecture discussion
- `requirements.txt`: Python dependencies
- `config.yaml`: configuration values

# Environment
- Windows 10/11
- Python 3.11
- Java 17
- Hadoop Windows binaries (`winutils.exe`, `hadoop.dll`)
- VS Code
- PySpark

# Setup
```powershell
.venv\Scripts\Activate.ps1
$env:JAVA_HOME="C:\Program Files\Java\jdk-17"
$env:HADOOP_HOME="C:\hadoop"
$env:Path="$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON=(Resolve-Path .venv\Scripts\python.exe).Path
$env:PYSPARK_DRIVER_PYTHON=(Resolve-Path .venv\Scripts\python.exe).Path
mkdir spark-temp -ErrorAction SilentlyContinue
$env:SPARK_LOCAL_DIRS="$PWD\spark-temp"
py -m pip install -r requirements.txt
Generate Data
py generate_data.py --rows 10000000 --output data_10m --seed 42 --chunks 20
Run Baseline
py pipeline.py --input data_10m --output out_local1 --master "local[1]" --shuffle_partitions 4 --output_partitions 4 --metrics_file outputs/metrics_local1.json
Run Distributed-Style Version
py pipeline.py --input data_10m --output out_local4 --master "local[4]" --shuffle_partitions 16 --output_partitions 16 --metrics_file outputs/metrics_local4.json
Partition Tuning
py pipeline.py --input data_10m --output out_p8 --master "local[4]" --shuffle_partitions 8 --output_partitions 8 --metrics_file outputs/metrics_p8.json
py pipeline.py --input data_10m --output out_p16 --master "local[4]" --shuffle_partitions 16 --output_partitions 16 --metrics_file outputs/metrics_p16.json
py pipeline.py --input data_10m --output out_p32 --master "local[4]" --shuffle_partitions 32 --output_partitions 32 --metrics_file outputs/metrics_p32.json
Plot Generation
py make_plots.py
Reproducibility

The synthetic data generator uses a fixed random seed. Running the same command with the same seed produces reproducible data.

Notes

Spark UI is available at http://localhost:4040 while jobs are running.