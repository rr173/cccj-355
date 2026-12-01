"""Uvicorn entry point for the management backend.

Run with:
    python -m locker.run_backend --db ./data/backend.db \
        --hardware-url http://127.0.0.1:8001 \
        --settlement-url http://127.0.0.1:8002 --port 8000
"""
from __future__ import annotations

import argparse

import uvicorn

from .backend import create_backend_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Locker management backend")
    parser.add_argument("--db", default="./data/backend.db")
    parser.add_argument("--hardware-url", default="http://127.0.0.1:8001")
    parser.add_argument("--settlement-url", default="http://127.0.0.1:8002")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--sync-interval", type=float, default=0.1)
    args = parser.parse_args()

    app = create_backend_app(
        args.db, args.hardware_url,
        settlement_base_url=args.settlement_url,
        start_background_worker=True,
        sync_interval=args.sync_interval,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
