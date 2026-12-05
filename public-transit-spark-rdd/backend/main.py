"""FastAPI backend serving the Spark RDD Public Transit Pipeline API."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_RAW_DIR = PROJECT_ROOT / "data" / "raw"
METRICS_FILE = PROJECT_ROOT / "data" / "metrics" / "latest_run.json"

app = FastAPI(
    title="Public Transit Spark RDD Pipeline API",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class GenerateDataRequest(BaseModel):
    rows: int = Field(default=50000, ge=100, le=1000000)
    noise: float = Field(default=0.15, ge=0.0, le=0.9)


class PipelineRunRequest(BaseModel):
    input_file: str | None = None


_job_lock = threading.Lock()
_job_state: dict[str, Any] = {
    "job_id": None,
    "status": "idle",
    "started_at": None,
    "finished_at": None,
    "elapsed_seconds": 0.0,
    "last_error": None,
    "input_file": None,
}


def _read_latest_metrics() -> dict[str, Any]:
    if not METRICS_FILE.exists():
        raise HTTPException(
            status_code=404,
            detail="No pipeline run found yet. Run the Spark RDD pipeline first.",
        )
    with open(METRICS_FILE, mode="r", encoding="utf-8") as fh:
        return json.load(fh)


def _run_pipeline_worker(job_id: str, input_file: str | None) -> None:
    cmd = [sys.executable, "-m", "src.pipeline"]
    if input_file:
        cmd.extend(["--input", input_file])

    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        with _job_lock:
            _job_state["finished_at"] = time.time()
            _job_state["elapsed_seconds"] = round(
                _job_state["finished_at"] - _job_state["started_at"], 2
            )
            if proc.returncode == 0:
                _job_state["status"] = "completed"
                _job_state["last_error"] = None
            else:
                _job_state["status"] = "failed"
                raw_err = (proc.stderr or proc.stdout or "Unknown Spark error").strip()
                last_lines = "\n".join(raw_err.splitlines()[-30:])
                _job_state["last_error"] = last_lines
    except Exception as exc:
        with _job_lock:
            _job_state["finished_at"] = time.time()
            _job_state["elapsed_seconds"] = round(
                _job_state["finished_at"] - _job_state["started_at"], 2
            )
            _job_state["status"] = "failed"
            _job_state["last_error"] = str(exc)


@app.get("/api/health")
def health_check() -> dict[str, str]:
    return {"status": "ok", "engine": "Apache Spark RDD"}


@app.post("/api/generate-data")
def generate_data(payload: GenerateDataRequest) -> dict[str, Any]:
    DATA_RAW_DIR.mkdir(parents=True, exist_ok=True)
    output_file = DATA_RAW_DIR / "transit_raw.csv"
    cmd = [
        sys.executable,
        str(PROJECT_ROOT / "scripts" / "generate_sample_data.py"),
        "--rows",
        str(payload.rows),
        "--noise",
        str(payload.noise),
        "--output",
        str(output_file),
    ]
    proc = subprocess.run(
        cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True, check=False
    )
    if proc.returncode != 0:
        raise HTTPException(
            status_code=500,
            detail=f"Data generation failed: {proc.stderr or proc.stdout}",
        )
    size_bytes = output_file.stat().st_size
    return {
        "file_path": str(output_file),
        "file_name": output_file.name,
        "rows": payload.rows,
        "noise": payload.noise,
        "size_bytes": size_bytes,
        "size_mb": round(size_bytes / (1024 * 1024), 3),
    }


@app.post("/api/upload")
async def upload_csv(file: UploadFile = File(...)) -> dict[str, Any]:
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only .csv files are supported.")
    DATA_RAW_DIR.mkdir(parents=True, exist_ok=True)
    safe_name = Path(file.filename).name
    dest = DATA_RAW_DIR / safe_name
    content = await file.read()
    dest.write_bytes(content)
    return {
        "file_path": str(dest),
        "file_name": safe_name,
        "size_bytes": len(content),
        "size_mb": round(len(content) / (1024 * 1024), 3),
    }


@app.post("/api/pipeline/run")
def run_pipeline_endpoint(payload: PipelineRunRequest | None = None) -> dict[str, Any]:
    with _job_lock:
        if _job_state["status"] == "running":
            raise HTTPException(
                status_code=409,
                detail="A Spark RDD pipeline job is already running.",
            )
        job_id = str(uuid.uuid4())[:8]
        input_file = payload.input_file if payload else None
        _job_state.update(
            {
                "job_id": job_id,
                "status": "running",
                "started_at": time.time(),
                "finished_at": None,
                "elapsed_seconds": 0.0,
                "last_error": None,
                "input_file": input_file,
            }
        )

    thread = threading.Thread(
        target=_run_pipeline_worker, args=(job_id, input_file), daemon=True
    )
    thread.start()
    return {"job_id": job_id, "status": "running"}


@app.get("/api/pipeline/status")
def get_pipeline_status() -> dict[str, Any]:
    with _job_lock:
        state = dict(_job_state)
        if state["status"] == "running" and state["started_at"] is not None:
            state["elapsed_seconds"] = round(time.time() - state["started_at"], 2)
        return state


@app.get("/api/metrics")
def get_metrics() -> dict[str, Any]:
    data = _read_latest_metrics()
    return {
        "run_timestamp": data.get("run_timestamp"),
        "input_file": data.get("input_file"),
        "execution_time_seconds": data.get("execution_time_seconds", 0.0),
        **data.get("metrics", {}),
    }


@app.get("/api/analytics/routes")
def get_route_analytics() -> list[dict[str, Any]]:
    data = _read_latest_metrics()
    return data.get("route_aggregations", [])


@app.get("/api/analytics/peak-hours")
def get_peak_hour_analytics() -> list[dict[str, Any]]:
    data = _read_latest_metrics()
    return data.get("peak_hours", [])


@app.get("/api/records")
def get_records(
    type: str = Query(default="cleaned", pattern="^(cleaned|quarantine)$"),
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=25, ge=1, le=200),
    search: str = Query(default=""),
) -> dict[str, Any]:
    data = _read_latest_metrics()
    records = data.get("samples", {}).get(type, [])

    if search.strip():
        q = search.strip().lower()
        records = [
            r
            for r in records
            if q in str(r.get("route_id", "")).lower()
            or q in str(r.get("rejection_reason", "")).lower()
            or q in str(r.get("trip_id", "")).lower()
        ]

    total = len(records)
    start = (page - 1) * limit
    end = start + limit
    return {
        "type": type,
        "page": page,
        "limit": limit,
        "total": total,
        "total_pages": max(1, (total + limit - 1) // limit),
        "records": records[start:end],
    }
