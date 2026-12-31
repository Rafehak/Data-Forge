import io
import math
import os
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

import asyncpg
import pandas as pd
from fastapi import FastAPI, File, HTTPException, UploadFile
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
