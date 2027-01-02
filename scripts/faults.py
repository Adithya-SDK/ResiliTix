"""Fault controls for the local five-node demonstration cluster."""

import argparse
import json

import httpx

from src.common.constants import NODE_IDS


NODE_URLS = {
    node: f"http://127.0.0.1:{8001 + index}"
    for index, node in enumerate(NODE_IDS)
}


def run_operation(operation, payload=None, client=None):
    if operation not in ("partition", "heal", "status"):
        raise ValueError("Unknown cluster operation")

    owns_client = client is None
    if owns_client:
        client = httpx.Client(timeout=2.0, trust_env=False)

    results = {}

    try:
        for node, url in NODE_URLS.items():
            try:
                endpoint = f"{url}/fault/{operation}"

                if operation == "status":
                    response = client.get(endpoint)
                else:
                    response = client.post(endpoint, json=payload)

                response.raise_for_status()
                data = response.json()

                if not isinstance(data, dict):
                    raise ValueError("Invalid response")

                if operation != "status" and data.get("ok") is not True:
                    raise ValueError("Operation not acknowledged")

                results[node] = {
                    "ok": True,
                    "data": data,
                }

            except (httpx.HTTPError, ValueError) as exc:
                results[node] = {
                    "ok": False,
                    "error": str(exc),
                }

    finally:
        if owns_client:
            client.close()

    return {
        "ok": all(result["ok"] for result in results.values()),
        "nodes": results,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Local cluster fault controls"
    )

    parser.add_argument(
        "operation",
        choices=["partition", "heal", "status"],
    )

    args = parser.parse_args()
    payload = None

    if args.operation == "partition":
        payload = {
            "group_a": ["node1", "node2", "node3"],
            "group_b": ["node4", "node5"],
        }

    result = run_operation(args.operation, payload)

    print(json.dumps(result, indent=2))

    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
