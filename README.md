# Spark SMS Revenue Analytics

SMS Revenue Analytics project using Apache Spark for big data processing and analytical report generation.


## Features

- ✅ Big data processing with **Apache Spark Structured Streaming**
- ✅ Generation of **4 analytical reports** using streaming approach
- ✅ Output storage in **MinIO** (S3-compatible object storage)
- ✅ Checkpointing for fault tolerance
- ✅ Clean and maintainable code with modular architecture
- ✅ Comprehensive tests for each report

## Quick Start

```bash
# 1. Clone and navigate
git clone <repository-url>
cd spark-sms-revenue-analytics

# 2. Install dependencies
pip install -r requirements.txt

# 3. Set JAVA_HOME (adjust path for your system)
export JAVA_HOME=/path/to/java

# 4. Start MinIO
docker-compose up -d

# 5. Place your data files in data/ directory
#    - data/REF_CBS_SMS2.csv
#    - data/Ref.xlsx

# 6. Run the project
python main.py
```

**That's it!** Reports will be generated and saved to both `output/` directory and MinIO.

For detailed step-by-step instructions, see [Step-by-Step Setup Guide](#step-by-step-setup-guide) below.

## Project Structure

```
spark-sms-revenue-analytics/
├── data/                       # Source data (in .gitignore)
│   ├── REF_CBS_SMS2.csv       # Main SMS data file
│   ├── Ref.xlsx                # Paytype reference table (Excel)
│   └── Ref.csv                 # Paytype reference table (CSV - for Spark)
├── output/                     # Report outputs (local backup)
│   ├── daily_revenue.csv                    # Report 1
│   ├── revenue_by_paytype_15min.csv         # Report 2
│   ├── report3_minmax_revenue_15min.csv     # Report 3
│   └── report4_revenue_with_count_15min.csv # Report 4
├── checkpoints/                 # Spark Structured Streaming checkpoints
├── src/                        # Source code
│   ├── config.py              # MinIO and Spark configuration
│   ├── streaming_data_loader.py  # Streaming data loading
│   ├── reference_loader.py    # Reference table loading
│   ├── minio_client.py         # MinIO connection and storage
│   ├── minio_streaming_writer.py  # MinIO streaming writer
│   └── reports/               # Report modules (each contains streaming and batch functions)
│       ├── daily_revenue.py           # Report 1: Daily revenue
│       │   ├── generate_daily_revenue_report_streaming()  # For Structured Streaming
│       │   └── generate_daily_revenue_report()            # For batch processing
│       ├── revenue_by_paytype.py     # Report 2: 15-minute revenue by paytype
│       │   ├── generate_revenue_by_paytype_report_streaming()
│       │   └── generate_revenue_by_paytype_report()
│       ├── minmax_revenue.py          # Report 3: Min/Max revenue
│       │   ├── generate_minmax_revenue_report_streaming()
│       │   └── generate_minmax_revenue_report()
│       └── revenue_with_count.py      # Report 4: Revenue with record count
│           ├── generate_revenue_with_count_report_streaming()
│           └── generate_revenue_with_count_report()
├── tests/                      # Tests
│   ├── test_report1.py        # Test for report 1
│   ├── test_report2.py        # Test for report 2
│   ├── test_report3.py        # Test for report 3
│   └── test_report4.py        # Test for report 4
├── docker-compose.yml          # Docker Compose configuration for MinIO
├── main.py                     # Main entry point
├── requirements.txt           # Python dependencies
└── README.md                  # This file
```

## Reports

### Report 1: Daily Revenue
Calculates daily revenue in Toman using Structured Streaming.

**Output**: 
- Local: `output/daily_revenue.csv`
- MinIO: `reports/daily_revenue.csv`
- Columns: `RECORD_DATE`, `revenue` (Toman)

**Example**:
```
RECORD_DATE,revenue
2020-08-30,9386861.7425
```

### Report 2: 15-minute Revenue by Paytype
Calculates revenue with 15-minute granularity per paytype using Structured Streaming.

**Output**: 
- Local: `output/revenue_by_paytype_15min.csv`
- MinIO: `reports/revenue_by_paytype_15min.csv`
- Columns: `RECORD_DATE`, `Pay type`, `revenue` (Toman)

**Example**:
```
RECORD_DATE,Pay type,revenue
2020/08/30 00:00:00,0,1722946.7623
2020/08/30 00:00:00,1,652891.4726
2020/08/30 00:15:00,0,1661709.3633
```

### Report 3: Min/Max Revenue
Calculates maximum and minimum revenue with 15-minute granularity per paytype using Structured Streaming. For each 15-minute window, shows the revenue and indicates if it's a peak (maximum) or minimum.

**Output**: 
- Local: `output/report3_minmax_revenue_15min.csv`
- MinIO: `reports/minmax_revenue_15min.csv`
- Columns: `RECORD_DATE`, `Pay type`, `revenue`, `min_revenue`, `max_revenue`, `is_peak`, `is_minimum` (Toman)

**Example**:
```
RECORD_DATE,Pay type,revenue,min_revenue,max_revenue,is_peak,is_minimum
2020/08/30 00:00:00,0,1722946.7623,1661709.3633,1772425.2474,No,No
2020/08/30 00:00:00,1,652891.4726,620119.0979,652891.4726,Yes,No
2020/08/30 00:30:00,0,1772425.2474,1661709.3633,1772425.2474,Yes,No
2020/08/30 00:15:00,0,1661709.3633,1661709.3633,1772425.2474,No,Yes
```

**Explanation:**
- `revenue`: Revenue for this specific 15-minute window
- `min_revenue`: Minimum revenue for this paytype across all windows
- `max_revenue`: Maximum revenue (peak) for this paytype across all windows
- `is_peak`: "Yes" if this window has the maximum revenue, "No" otherwise
- `is_minimum`: "Yes" if this window has the minimum revenue, "No" otherwise

### Report 4: Revenue with Record Count
Calculates revenue and record count with 15-minute granularity per paytype using Structured Streaming (with paytype names from reference table).

**Output**: 
- Local: `output/report4_revenue_with_count_15min.csv`
- MinIO: `reports/revenue_with_count_15min.csv`
- Columns: `RECORD_DATE`, `Pay type`, `Record_Count`, `revenue` (Toman)

**Example**:
```
RECORD_DATE,Pay type,Record_Count,revenue
2020/08/30 00:00:00,Prepaid,135930,1722946.7623
2020/08/30 00:00:00,Postpaid,53094,652891.4726
```

## What is MinIO?

**MinIO** is an object storage system with S3-compatible API. In this project, MinIO is used to store generated reports.

### Benefits:
- ✅ S3-compatible API
- ✅ Suitable for large file storage
- ✅ Can run in various environments (local, cloud, on-premise)
- ✅ Ideal for analytical data and reports

### Usage in this project:
- All generated reports are stored in MinIO
- MinIO configuration is in `src/config.py`
- `MinIOClient` class in `src/minio_client.py` handles MinIO communication
- If MinIO is not available, reports are saved to `output/` directory

### MinIO Configuration:
```python
MINIO_ENDPOINT = "localhost:9000"  # MinIO address
MINIO_ACCESS_KEY = "minioadmin"    # Access key
MINIO_SECRET_KEY = "minioadmin"    # Secret key
MINIO_BUCKET = "sms-reports"       # Bucket name
```

## Prerequisites

- **Python 3.8+**
- **Java 8+** (for Apache Spark)
- **Docker** and **Docker Compose** (for MinIO)
- **Apache Spark 3.5.0** (installed via pip)

## Step-by-Step Setup Guide

### Step 1: Clone the Repository

```bash
git clone <repository-url>
cd spark-sms-revenue-analytics
```

### Step 2: Install Python Dependencies

```bash
# Install required Python packages
pip install -r requirements.txt

# If you encounter permission issues on macOS, use:
pip install -r requirements.txt --break-system-packages
```

### Step 3: Install Java (if not already installed)

**For macOS (using Homebrew):**
```bash
brew install openjdk@11
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
```

**For macOS (using MacPorts):**
```bash
sudo port install openjdk11
export JAVA_HOME=/opt/local/Library/Java/JavaVirtualMachines/openjdk11/Contents/Home
```

**For Linux (Ubuntu/Debian):**
```bash
sudo apt-get update
sudo apt-get install openjdk-11-jdk
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

**Verify Java installation:**
```bash
java -version
echo $JAVA_HOME
```

### Step 4: Prepare Data Files

Place your data files in the `data/` directory:

```bash
# Create data directory if it doesn't exist
mkdir -p data

# Place your files:
# - data/REF_CBS_SMS2.csv (main SMS data file)
# - data/Ref.xlsx (paytype reference table)
```

**Note:** The `data/` directory is in `.gitignore` and won't be committed to the repository.

### Step 5: Start MinIO with Docker Compose

```bash
# Start MinIO service
docker-compose up -d

# Verify MinIO is running
docker-compose ps

# Check MinIO health
curl http://localhost:9000/minio/health/live
```

**MinIO Access:**
- **API Endpoint**: `http://localhost:9000`
- **Console UI**: `http://localhost:9001`
- **Username**: `minioadmin`
- **Password**: `minioadmin`

You can access the MinIO Console in your browser at `http://localhost:9001` to view uploaded files.

**Stop MinIO (when needed):**
```bash
docker-compose down
```

**Stop and remove volumes (clean start):**
```bash
docker-compose down -v
```

### Step 6: Set Environment Variables

```bash
# Set JAVA_HOME (required for Spark)
export JAVA_HOME=/path/to/java

# For macOS with MacPorts (example):
# export JAVA_HOME=/opt/local/Library/Java/JavaVirtualMachines/openjdk11/Contents/Home

# Optional: Set custom paths
export DATA_DIR=data
export OUTPUT_DIR=output
export CHECKPOINT_DIR=checkpoints
```

**Tip:** Add these to your `~/.bashrc` or `~/.zshrc` to make them permanent:
```bash
echo 'export JAVA_HOME=/path/to/java' >> ~/.zshrc
source ~/.zshrc
```

### Step 7: Run the Project

```bash
# Generate all reports using Structured Streaming
python main.py
```

This will:
1. ✅ Create streaming source from `data/REF_CBS_SMS2.csv`
2. ✅ Load reference table from `data/Ref.xlsx`
3. ✅ Generate all 4 reports using **Structured Streaming**
4. ✅ Save reports to **MinIO** (bucket: `sms-reports/reports/`)
5. ✅ Save reports to local `output/` directory
6. ✅ Use checkpointing for fault tolerance

### Step 8: Verify Results

**Check local output files:**
```bash
ls -lh output/
cat output/daily_revenue.csv
```

**Check MinIO files (via Python):**
```bash
python3 -c "
from minio import Minio
client = Minio('localhost:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)
objects = client.list_objects('sms-reports', prefix='reports/', recursive=True)
print('Files in MinIO:')
for obj in objects:
    print(f'  - {obj.object_name} ({obj.size} bytes)')
"
```

**Or access MinIO Console:**
Open `http://localhost:9001` in your browser and navigate to the `sms-reports` bucket.

## Usage

### Run all reports using Structured Streaming
```bash
# Make sure JAVA_HOME is set
export JAVA_HOME=/path/to/java

# Make sure MinIO is running
docker-compose up -d

# Run main script
python main.py
```

### Run individual tests
```bash
# Test report 1
python tests/test_report1.py

# Test report 2
python tests/test_report2.py

# Test report 3
python tests/test_report3.py

# Test report 4
python tests/test_report4.py
```

## Data Structure

### Main data file (`REF_CBS_SMS2.csv`)
Important columns:
- `RECORD_DATE`: Record date and time (format: `yyyy/MM/dd HH:mm:ss`)
- `PAYTYPE_515`: Payment type code (0 or 1)
- `DEBIT_AMOUNT_42`: Amount in milli-rial

### Reference table (`Ref.xlsx` or `Ref.csv`)
Columns:
- `PayType`: Code (0 or 1)
- `value`: Name (Prepaid or Postpaid)

## Currency Conversion

Input data is in **milli-rial**:
- 1 milli-rial = 0.001 rial
- 1 Toman = 10 rials
- Therefore: **1 milli-rial = 0.0001 Toman**
- Conversion: **milli-rial / 10000 = Toman**

### Example:
```
125,540 milli-rial = 125,540 / 10,000 = 12.554 Toman
```

## Architecture

### Code Structure:
The project follows a clean, modular architecture with separation of concerns:

1. **Data Layer**: 
   - `streaming_data_loader.py`: Creates Structured Streaming sources
   - `reference_loader.py`: Loads reference data (paytype mapping)

2. **Business Logic Layer**: 
   - `reports/*.py`: Each report module contains:
     - `generate_*_report_streaming()`: For Structured Streaming (used by `main.py`)
     - `generate_*_report()`: For batch processing (used by tests)

3. **Storage Layer**: 
   - `minio_client.py`: MinIO connection and batch DataFrame storage
   - `minio_streaming_writer.py`: Writes streaming DataFrames to MinIO

4. **Configuration Layer**: 
   - `config.py`: Centralized configuration for Spark, MinIO, and paths

### Design Patterns:
- **Separation of Concerns**: Business logic separated from I/O operations
- **DRY Principle**: No code duplication - report logic only in `src/reports/`
- **Modularity**: Each report is a self-contained module
- **Dependency Injection**: Components receive dependencies via constructors

### Structured Streaming Flow:
```
Data Source (CSV) 
  → StreamingDataLoader (creates streaming DataFrame)
  → Report Functions (process with Structured Streaming)
  → MinIOStreamingWriter (saves to MinIO via memory sink)
  → MinIO Storage + Local Output
```

## Code Organization

### Report Modules Structure
Each report module in `src/reports/` contains two functions:

1. **Streaming Function** (`generate_*_report_streaming()`):
   - Used by `main.py` for Structured Streaming
   - Processes streaming DataFrames
   - Uses watermarking and window operations
   - Returns streaming DataFrame

2. **Batch Function** (`generate_*_report()`):
   - Used by test scripts for batch processing
   - Processes static DataFrames
   - Returns batch DataFrame

This design ensures:
- ✅ No code duplication (DRY principle)
- ✅ Separation of concerns
- ✅ Easy testing with batch functions
- ✅ Production use with streaming functions

### Example Usage:

**In main.py (Structured Streaming):**
```python
from src.reports.daily_revenue import generate_daily_revenue_report_streaming

daily_revenue_streaming = generate_daily_revenue_report_streaming(streaming_df)
```

**In tests (Batch Processing):**
```python
from src.reports.daily_revenue import generate_daily_revenue_report

daily_revenue = generate_daily_revenue_report(batch_df)
```

## Testing

Each report has a separate test that:
- Loads the data using batch processing
- Generates the report using batch functions
- Displays results
- Saves CSV file to `output/` directory

**Note:** Tests use batch processing functions, while `main.py` uses streaming functions.

## Troubleshooting

### Java Not Found
**Error:** `JAVA_GATEWAY_EXITED` or `JAVA_HOME not set`

**Solution:**
```bash
# Find Java installation
/usr/libexec/java_home -V

# Set JAVA_HOME
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
# or manually:
export JAVA_HOME=/path/to/java
```

### MinIO Connection Refused
**Error:** `Connection refused` when connecting to MinIO

**Solution:**
```bash
# Check if MinIO is running
docker-compose ps

# Start MinIO if not running
docker-compose up -d

# Check MinIO logs
docker-compose logs minio

# Verify MinIO is accessible
curl http://localhost:9000/minio/health/live
```

### Port Already in Use
**Error:** Port 9000 or 9001 already in use

**Solution:**
```bash
# Find process using the port
lsof -i :9000
lsof -i :9001

# Stop the process or change ports in docker-compose.yml
```

### PySpark Import Error
**Error:** `ModuleNotFoundError: No module named 'pyspark'`

**Solution:**
```bash
# Install PySpark
pip install pyspark

# Or install all dependencies
pip install -r requirements.txt
```

### Permission Denied (macOS)
**Error:** Permission denied when installing packages

**Solution:**
```bash
# Use --break-system-packages flag
pip install -r requirements.txt --break-system-packages
```

### Checkpoint Directory Issues
**Error:** Issues with checkpoint directory

**Solution:**
```bash
# Remove old checkpoints
rm -rf checkpoints/

# Re-run the application
python main.py
```

## Notes

### Apache Spark Structured Streaming
This project uses **Apache Spark Structured Streaming** for processing data. The streaming approach provides:

- **Real-time Processing**: Data is processed as it arrives (using `readStream`)
- **Fault Tolerance**: Checkpointing ensures recovery from failures
- **Scalability**: Can handle large datasets efficiently
- **Watermarking**: Handles late-arriving data with `withWatermark()`
- **Window Operations**: 15-minute windows for time-based aggregations
- **Memory Sink**: Uses memory tables for Complete output mode

**Implementation Details:**
- All reports use `readStream` to create streaming DataFrames
- Window operations with 15-minute intervals for time-based reports
- Complete output mode for full result sets
- Memory sink for intermediate storage before MinIO upload
- Checkpointing for each report query

### MinIO
MinIO is managed via Docker Compose. If MinIO is not available, reports are only saved to the `output/` directory.

**MinIO Management:**
```bash
# Start MinIO
docker-compose up -d

# Stop MinIO
docker-compose down

# View MinIO logs
docker-compose logs -f minio

# Restart MinIO
docker-compose restart minio

# Stop and remove volumes (clean start)
docker-compose down -v
```

## License

This project is created for technical assessment purposes.

---

**Note**: This project uses Apache Spark for big data processing and generates analytical reports. All reports are generated in CSV format and stored in MinIO.
