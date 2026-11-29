"""Small HTTP load smoke test against a running harness server.

Usage:
    python scripts/load_test.py --base-url http://127.0.0.1:8000 --concurrency 10 --requests 50
"""

from __future__ import annotations

import argparse
import concurrent.futures
import time

import httpx


def one_request(base_url: str, index: int) -> int:
    with httpx.Client(timeout=60.0, trust_env=False) as client:
        session = client.post(
            f"{base_url}/v1/sessions",
            json={"title": f"load-{index}", "allowed_tools": ["calculator"]},
        )
        session.raise_for_status()
        sid = session.json()["session_id"]
        run = client.post(
            f"{base_url}/v1/runs",
            json={"session_id": sid, "input": "Calculate 2+2"},
        )
        run.raise_for_status()
        return run.json()["status"] == "completed"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--requests", type=int, default=50)
    args = parser.parse_args()

    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [
            pool.submit(one_request, args.base_url, index)
            for index in range(args.requests)
        ]
        results = [future.result() for future in futures]
    elapsed = time.perf_counter() - started
    ok = sum(1 for result in results if result)
    print(
        f"requests={args.requests} concurrency={args.concurrency} "
        f"completed={ok} elapsed={elapsed:.2f}s rps={args.requests / elapsed:.2f}"
    )


if __name__ == "__main__":
    main()
