# Large Scale Public Transportation Data Processing and Cleaning Pipeline using Spark RDD

5th-Semester Big Data Technology Mini Project implemented with **PySpark (strictly Spark RDD APIs)**, **FastAPI**, and **React + Vite + Tailwind CSS**.

## Architecture
- **Ingestion (`src/ingestion/rdd_loader.py`)**: Loads raw transit CSV files into partitioned Spark RDDs and strips headers via `mapPartitionsWithIndex`.
- **Schema Validation (`src/cleaning/schema_validator.py`)**: Validates column counts, timestamps, and numeric types, routing malformed rows to quarantine with a `rejection_reason`.
- **Deduplication (`src/cleaning/deduplicator.py`)**: Deduplicates records by `trip_id` using `map` + `reduceByKey`.
- **Anomaly Filtering (`src/cleaning/anomaly_filter.py`)**: Filters out-of-bounds GPS coordinates, negative fares/passengers, and extreme delays (`> 180` mins), unioning rejected rows into the quarantine RDD.
- **Transformations (`src/transformations/`)**: Computes per-route ridership, trip count, average delay, revenue, and 24-hour peak demand via key-value RDD `reduceByKey` aggregations.
- **Metrics (`src/utils/metrics_logger.py`)**: Tracks `total_records`, `valid_records`, `schema_errors`, `duplicates_removed`, and `anomalies_filtered` using Spark Accumulators.

## Setup & Installation

### 1. Python Dependencies
```bash
cd public-transit-spark-rdd
pip install -r requirements.txt
```

### 2. Frontend Dependencies
```bash
cd frontend
npm install
```

## Running the Project

### Run Unit Tests
```bash
pytest tests/
```

### Generate Sample Data & Run Spark RDD Pipeline (CLI)
```bash
python scripts/generate_sample_data.py --rows 50000 --noise 0.15 --output data/raw/transit_raw.csv
python -m src.pipeline
```

### Start FastAPI Backend
```bash
uvicorn backend.main:app --reload --port 8000
```

### Start React Frontend Dashboard
```bash
cd frontend
npm run dev
```
