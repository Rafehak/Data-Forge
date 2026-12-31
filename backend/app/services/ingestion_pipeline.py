import json
from contextlib import asynccontextmanager
from typing import Iterable, Type, TypeVar
from uuid import UUID
from pydantic import BaseModel, ValidationError

ModelT = TypeVar("ModelT", bound=BaseModel)


@asynccontextmanager
async def ingestion_run(conn, source_name: str, pipeline_stage: str = "ingest"):
    run_id: UUID = await conn.fetchval(
        """
        INSERT INTO audit.ingestion_runs (source_name, pipeline_stage, status)
        VALUES ($1, $2, 'running')
        RETURNING run_id
        """,
        source_name,
        pipeline_stage,
    )
    metrics = {"received": 0, "accepted": 0, "quarantined": 0, "error": None}
    try:
        yield run_id, metrics
        status = (
            "failed"
            if metrics["error"] and metrics["accepted"] == 0
            else ("partial" if metrics["quarantined"] > 0 else "success")
        )
        await conn.execute(
            """
            UPDATE audit.ingestion_runs
            SET status = $2,
                rows_received = $3,
                rows_accepted = $4,
                rows_quarantined = $5,
                error_summary = $6,
                finished_at = NOW()
            WHERE run_id = $1
            """,
            run_id,
            status,
            metrics["received"],
            metrics["accepted"],
            metrics["quarantined"],
            metrics["error"],
        )
    except Exception as exc:
        await conn.execute(
            """
            UPDATE audit.ingestion_runs
            SET status = 'failed',
                rows_received = $2,
                rows_accepted = $3,
                rows_quarantined = $4,
                error_summary = $5,
                finished_at = NOW()
            WHERE run_id = $1
            """,
            run_id,
            metrics["received"],
            metrics["accepted"],
            metrics["quarantined"],
            str(exc)[:1000],
        )
        raise


def validate_records(raw_records: Iterable[dict], schema: Type[ModelT]):
    valid: list[ModelT] = []
    quarantined: list[tuple[dict, str]] = []
    for record in raw_records:
        try:
            valid.append(schema.model_validate(record))
        except ValidationError as exc:
            reasons = "; ".join(
                f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}"
                for err in exc.errors()
            )
            quarantined.append((record, reasons))
    return valid, quarantined


async def write_quarantine(
    conn,
    run_id: UUID,
    source_name: str,
    quarantined: list[tuple[dict, str]],
):
    if not quarantined:
        return
    rows = [
        (run_id, source_name, json.dumps(payload, default=str), reason)
        for payload, reason in quarantined
    ]
    await conn.executemany(
        """
        INSERT INTO audit.quarantine_records (run_id, source_name, payload, failure_reason)
        VALUES ($1, $2, $3::jsonb, $4)
        """,
        rows,
    )


async def write_raw_tabular(
    conn,
    run_id: UUID,
    source_name: str,
    source_file: str,
    valid_records: list[tuple[int, dict]],
):
    if not valid_records:
        return
    rows = [
        (run_id, source_name, source_file, row_num, json.dumps(payload, default=str))
        for row_num, payload in valid_records
    ]
    await conn.executemany(
        """
        INSERT INTO raw.tabular_records (run_id, source_name, source_file, row_number, record_data)
        VALUES ($1, $2, $3, $4, $5::jsonb)
        """,
        rows,
    )
