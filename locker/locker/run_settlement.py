"""Uvicorn entry point for the standalone mock settlement service.

Run with:
    python -m locker.run_settlement --db ./data/settlement.db --port 8002
"""
from __future__ import annotations

import argparse

import uvicorn

from .settlement import create_settlement_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Mock settlement service")
    parser.add_argument("--db", default="./data/settlement.db")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8002)
    parser.add_argument("--poll-interval", type=float, default=0.05)
    args = parser.parse_args()

    app = create_settlement_app(args.db, start_background_worker=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
