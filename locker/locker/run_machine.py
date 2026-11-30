"""Uvicorn entry point for the standalone cabinet simulator.

Run with:
    python -m locker.run_machine --db ./data/machine.db --port 8001
"""
from __future__ import annotations

import argparse

import uvicorn

from .machine import create_machine_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Locker cabinet simulator")
    parser.add_argument("--db", default="./data/machine.db")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--poll-interval", type=float, default=0.05)
    args = parser.parse_args()

    app = create_machine_app(args.db, start_background_worker=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
