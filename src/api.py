
"""Local mock app API. Restart the API after regenerating the snapshot."""

import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query, Request

SOURCE = Path(__file__).resolve().parents[1] / "data/source/app/transactions.json"


def utc_timestamp(value):
    """Parse an ISO timestamp, requiring a timezone offset."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if dt.tzinfo is None:
        raise ValueError(
            "Timestamp must include a timezone (e.g. Z or +05:30)"
        )

    return dt.astimezone(timezone.utc)


def create_app(source=SOURCE):

    @asynccontextmanager
    async def lifespan(app):
        records = json.loads(
            Path(source).read_text(encoding="utf-8")
        )

        records.sort(
            key=lambda r: (
                utc_timestamp(r["updated_at"]),
                r["transaction_id"]
            )
        )

        app.state.records = [
            (utc_timestamp(r["updated_at"]), r)
            for r in records
        ]

        app.state.by_id = {
            r["transaction_id"]: r for r in records
        }

        if len(records) != len(app.state.by_id):
            raise ValueError("Duplicate app transaction IDs")

        yield

    app = FastAPI(
        title="Mock UPI Customer App",
        version="1.0.0",
        lifespan=lifespan
    )

    # Root and health endpoints
    @app.get("/")
    @app.get("/health")
    def health():
        return {
            "status": "ok",
            "records": len(app.state.records),
            "synthetic": True
        }

    # Fetch transactions with pagination and filtering
    @app.get("/transactions")
    def transactions(
        request: Request,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
        updated_after: str | None = None,
        updated_before: str | None = None,
    ):
        try:
            lower = (
                utc_timestamp(updated_after)
                if updated_after else None
            )

            upper = (
                utc_timestamp(updated_before)
                if updated_before else None
            )

            if (
                lower is not None
                and upper is not None
                and lower >= upper
            ):
                raise ValueError(
                    "updated_after must be earlier than updated_before"
                )

        except ValueError as error:
            raise HTTPException(
                status_code=400,
                detail=str(error)
            ) from error

        # Exclusive lower bound and inclusive upper bound
        filtered = [
            row for ts, row in app.state.records
            if (lower is None or ts > lower)
            and (upper is None or ts <= upper)
        ]

        page = filtered[offset:offset + limit]

        next_url = None

        if offset + limit < len(filtered):
            next_url = str(
                request.url.include_query_params(
                    offset=offset + limit,
                    limit=limit
                )
            )

        return {
            "total": len(filtered),
            "count": len(page),
            "limit": limit,
            "offset": offset,
            "next": next_url,
            "data": page
        }

    # Fetch individual transaction
    @app.get("/transactions/{transaction_id}")
    def transaction(transaction_id: str):
        row = app.state.by_id.get(transaction_id)

        if row is None:
            raise HTTPException(
                status_code=404,
                detail="Transaction not found"
            )

        return row

    return app


app = create_app()
