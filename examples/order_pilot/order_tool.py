"""Synthetic data lookup implementing the sandbox stdin/stdout protocol."""

import json
import sys
import time

ORDERS = {
    ("pilot", "alice", "DEMO-701"): "SHIPPED",
    ("pilot", "alice", "DEMO-704"): "PACKING",
    ("other", "bob", "DEMO-702"): "DELIVERED",
}


def main():
    request = json.load(sys.stdin)
    order_id = request["arguments"]["order_id"]
    context = request["context"]
    status = ORDERS.get((context["tenant_id"], context["user_id"], order_id))
    if status and order_id == "DEMO-704":
        time.sleep(60)
    result = {
        "outcome": "FOUND" if status else "NOT_FOUND",
        "order_id": order_id,
        "status": status,
    }
    json.dump({"result": result}, sys.stdout)


if __name__ == "__main__":
    main()
