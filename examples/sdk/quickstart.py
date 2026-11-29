"""Minimal Python SDK usage example."""

from agent_harness.sdk import HarnessClient

with HarnessClient("http://127.0.0.1:8000", api_key="hk_...") as client:
    session = client.create_session(title="sdk-demo", allowed_tools=["calculator"])
    run = client.create_run(session["session_id"], "Calculate 2 + 2")
    print("run:", run["status"], run.get("final_output"))

    for event in client.stream_run(session["session_id"], "What time is it?"):
        if event["event"] == "token.delta":
            print(event["data"]["data"]["delta"], end="")
    print()
