import subprocess
import io
import math
import os
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

import asyncpg
import pandas as pd
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, ConfigDict

from app.services.ingestion_pipeline import (
    ingestion_run,
    validate_records,
    write_quarantine,
    write_raw_tabular,
)


def build_database_url() -> str:
    env_url = os.getenv("DATABASE_URL")
    if env_url and "@postgres:" not in env_url:
        return env_url
    user = os.getenv("POSTGRES_USER", "dataforge")
    password = os.getenv("POSTGRES_PASSWORD", "dataforge")
    host = os.getenv("POSTGRES_HOST", "127.0.0.1")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "dataforge")
    return f"postgresql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{db}"


def sanitize_json_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, dict):
        return {k: sanitize_json_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [sanitize_json_value(v) for v in value]
    if isinstance(value, float):
        return None if not math.isfinite(value) else value
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


DATABASE_URL = build_database_url()

app = FastAPI(title="DataForge API", version="0.1.0")
pool: asyncpg.Pool | None = None


class TabularRow(BaseModel):
    model_config = ConfigDict(extra="allow")


def split_dataframe_rows(df: pd.DataFrame) -> tuple[list[tuple[int, dict]], list[tuple[dict, str]]]:
    cleaned = df.astype(object).where(pd.notna(df), None)
    candidates: list[tuple[int, dict]] = []
    quarantined: list[tuple[dict, str]] = []

    for idx, raw_record in enumerate(cleaned.to_dict(orient="records"), start=1):
        record = sanitize_json_value(raw_record)
        if all(v is None or (isinstance(v, str) and not v.strip()) for v in record.values()):
            quarantined.append((record, "row is completely empty"))
        else:
            candidates.append((idx, record))

    payloads = [rec for _, rec in candidates]
    valid_models, schema_errors = validate_records(payloads, TabularRow)

    valid_rows: list[tuple[int, dict]] = []
    valid_iter = iter(valid_models)
    err_iter = iter(schema_errors)

    for row_num, rec in candidates:
        try:
            model = next(valid_iter)
            valid_rows.append((row_num, sanitize_json_value(model.model_dump())))
        except StopIteration:
            _, reason = next(err_iter)
            quarantined.append((rec, reason))

    return valid_rows, quarantined


@app.on_event("startup")
async def startup():
    global pool
    pool = await asyncpg.create_pool(dsn=build_database_url(), min_size=1, max_size=5)


@app.on_event("shutdown")
async def shutdown():
    global pool
    if pool is not None:
        await pool.close()


@app.get("/health")
def health():
    return {"status": "ok", "service": "dataforge-api"}


@app.post("/ingest/tabular")
async def ingest_tabular(file: UploadFile = File(...)):
    if pool is None:
        raise HTTPException(status_code=503, detail="Database pool not initialized")

    filename = Path(file.filename or "upload.csv").name
    content = await file.read()

    try:
        if filename.lower().endswith(".csv"):
            df = pd.read_csv(io.BytesIO(content))
        elif filename.lower().endswith((".xlsx", ".xls")):
            df = pd.read_excel(io.BytesIO(content))
        else:
            raise HTTPException(status_code=400, detail="Unsupported file type; use CSV or Excel")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Failed to parse file: {exc}")

    source_name = filename.rsplit(".", 1)[0]

    try:
        async with pool.acquire() as conn:
            async with ingestion_run(conn, source_name=source_name, pipeline_stage="ingest") as (run_id, metrics):
                metrics["received"] = len(df)
                valid_rows, bad_rows = split_dataframe_rows(df)

                async with conn.transaction():
                    await write_quarantine(conn, run_id, source_name, bad_rows)
                    await write_raw_tabular(conn, run_id, source_name, filename, valid_rows)

                metrics["accepted"] = len(valid_rows)
                metrics["quarantined"] = len(bad_rows)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}")

    return {
        "run_id": str(run_id),
        "filename": filename,
        "rows_received": len(df),
        "rows_accepted": len(valid_rows),
        "rows_quarantined": len(bad_rows),
        "columns": list(df.columns),
    }

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = REPO_ROOT / "dbt_project"
VENV_DBT = REPO_ROOT / ".venv" / "Scripts" / "dbt.exe"


@app.get("/api/summary")
async def api_summary():
    if pool is None:
        raise HTTPException(status_code=503, detail="Database pool is not initialized")

    queries = {
        "runs": "SELECT COUNT(*) FROM audit.ingestion_runs",
        "quarantine": "SELECT COUNT(*) FROM audit.quarantine_records",
        "raw": "SELECT COUNT(*) FROM raw.tabular_records",
        "staging": "SELECT COUNT(*) FROM analytics_staging.stg_tabular_records",
        "marts_fct": "SELECT COUNT(*) FROM analytics_marts.fct_tabular_records",
    }
    counts = {}
    async with pool.acquire() as conn:
        for key, sql in queries.items():
            counts[key] = await conn.fetchval(sql)
        rows = await conn.fetch(
            """
            SELECT run_id::text, status, rows_received, rows_accepted, staged_rows, quarantined_rows, total_amount
            FROM analytics_marts.mart_ingestion_run_summary
            ORDER BY started_at DESC
            LIMIT 5
            """
        )
    latest_runs = [dict(r) for r in rows]
    return {"counts": counts, "latest_runs": latest_runs}


@app.post("/api/dbt-build")
def api_dbt_build():
    env = os.environ.copy()
    env["DBT_PROFILES_DIR"] = str(DBT_DIR)
    env.setdefault("POSTGRES_HOST", "127.0.0.1")
    proc = subprocess.run(
        [str(VENV_DBT), "build", "--no-partial-parse"],
        cwd=str(DBT_DIR),
        env=env,
        capture_output=True,
        text=True,
    )
    return {"returncode": proc.returncode, "output": (proc.stdout or "") + (proc.stderr or "")}


@app.get("/ui", response_class=HTMLResponse)
def pipeline_console():
    return """<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>DataForge Console</title>
  <style>
    body { font-family: ui-monospace, Consolas, monospace; background: #0b1020; color: #e2e8f0; margin: 24px; }
    .bar { display: flex; gap: 10px; flex-wrap: wrap; margin-bottom: 14px; }
    button, input[type=file] { background: #1e293b; color: #f8fafc; border: 1px solid #334155; padding: 8px 12px; border-radius: 6px; cursor: pointer; }
    button.primary { background: #0284c7; border-color: #0369a1; }
    pre { background: #020617; border: 1px solid #1e293b; padding: 16px; border-radius: 8px; min-height: 420px; white-space: pre-wrap; line-height: 1.45; }
    .cards { display: grid; grid-template-columns: repeat(5, minmax(110px, 1fr)); gap: 10px; margin-bottom: 14px; }
    .card { background: #111827; border: 1px solid #1f2937; padding: 12px; border-radius: 8px; }
    .card .k { font-size: 12px; color: #94a3b8; }
    .card .v { font-size: 22px; font-weight: 700; margin-top: 4px; }
  </style>
</head>
<body>
  <h2>DataForge Pipeline Console</h2>
  <div class="cards" id="cards"></div>
  <div class="bar">
    <input type="file" id="csvFile" accept=".csv" />
    <button class="primary" onclick="uploadCsv()">Ingest CSV</button>
    <button onclick="runDbt()">Run dbt Build</button>
    <button onclick="refreshStats()">Refresh Counts</button>
  </div>
  <pre id="screen">Ready. Upload a CSV or click Run dbt Build.</pre>
  <script>
    const screen = document.getElementById("screen");
    const log = (msg) => { screen.textContent += "\\n" + msg; screen.scrollTop = screen.scrollHeight; };

    async function refreshStats() {
      const res = await fetch("/api/summary");
      const data = await res.json();
      const cards = document.getElementById("cards");
      const counts = data.counts || {};
      cards.innerHTML = ["runs","quarantine","raw","staging","marts_fct"].map(k =>
        `<div class="card"><div class="k">${k}</div><div class="v">${counts[k] ?? 0}</div></div>`
      ).join("");
      screen.textContent = JSON.stringify(data.latest_runs, null, 2);
    }

    async function uploadCsv() {
      const f = document.getElementById("csvFile").files[0];
      if (!f) return alert("Pick a CSV file first.");
      const fd = new FormData();
      fd.append("file", f);
      log("=== POST /ingest/tabular ===");
      const res = await fetch("/ingest/tabular", { method: "POST", body: fd });
      log(await res.text());
      await refreshStats();
    }

    async function runDbt() {
      log("=== dbt build --no-partial-parse ===");
      const res = await fetch("/api/dbt-build", { method: "POST" });
      const data = await res.json();
      log(data.output);
      await refreshStats();
    }

    refreshStats();
  </script>
</body>
</html>"""