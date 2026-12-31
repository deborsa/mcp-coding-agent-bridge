#!/usr/bin/env python3
"""Exercise MCP stdio against a fake Unix-socket broker."""

import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("incomplete gateway frame")
        data.extend(chunk)
    return data


def broker(listener):
    with listener.accept()[0] as connection:
        connection.settimeout(5)
        length = struct.unpack("!I", read_exact(connection, 4))[0]
        assert length <= 256 * 1024
        request = json.loads(read_exact(connection, length))
        assert request.pop("stream") is True
        assert request.pop("request") == {
            "operation": "submit",
            "thread_id": None, "message":"Reply with test marker",
            "idempotency_key":"22222222-2222-4222-8222-222222222222",
            "async":False, "model":None, "project":None,"agent":"codex", "permissions":None,
        }
        assert not request
        for frame in (
            {"progress": {"request_id": "r", "entries": [{"seq": 1, "step": "command"}]}},
            {"final": {"status": "completed", "result": "test marker"}},
        ):
            reply = json.dumps(frame).encode()
            connection.sendall(struct.pack("!I", len(reply)) + reply)
            time.sleep(0.2)


def run(binary):
    with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX) as listener:
        path = str(Path(directory) / "broker.sock")
        listener.bind(path)
        listener.listen()
        listener.settimeout(8)
        messages = [
            {"id": 1, "method": "initialize", "params": {
                "protocolVersion": "2025-11-25", "capabilities": {},
                "clientInfo": {"name": "stdio-test", "version": "0.1"},
            }},
            {"method": "notifications/initialized"},
            {"id": 2, "method": "tools/list"},
            {"id": 3, "method": "tools/call", "params": {
                "_meta": {"progressToken": "p1"},
                "name": "agent_send", "arguments": {
                    "agent": "codex",
                    "thread_id": None, "message": "Reply with test marker",
                    "idempotency_key": "22222222-2222-4222-8222-222222222222",
                },
            }},
        ]
        with ThreadPoolExecutor(max_workers=1) as executor:
            fake = executor.submit(broker, listener)
            with subprocess.Popen(
                [binary, "mcp", path, str(os.getuid())], stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ) as process:
                try:
                    responses = {}
                    notes = []
                    for message in messages:
                        print(json.dumps(dict(message, jsonrpc="2.0")), file=process.stdin, flush=True)
                        if "id" in message:
                            response = json.loads(process.stdout.readline())
                            while "id" not in response:
                                notes.append(response)
                                response = json.loads(process.stdout.readline())
                            assert response["id"] == message["id"], response
                            responses[response["id"]] = response
                    tools = {tool["name"]: tool for tool in responses[2]["result"]["tools"]}
                    assert set(tools) == {"agent_projects", "agent_send", "agent_models", "agent_result", "agent_cancel", "agent_threads"}
                    assert tools["agent_threads"]["annotations"]["readOnlyHint"] is True
                    assert tools["agent_send"]["annotations"]["readOnlyHint"] is False
                    schema = tools["agent_send"]["inputSchema"]
                    assert {"agent", "thread_id"} <= set(schema["required"])
                    assert set(schema["properties"]["thread_id"]["type"]) == {"string", "null"}
                    result = responses[3]["result"]
                    assert result["structuredContent"]["result"] == "test marker"
                    assert "test marker" in result["content"][0]["text"]
                    fake.result(timeout=5)
                    values = [n["params"] for n in notes if n["method"] == "notifications/progress"]
                    assert all(v["progressToken"] == "p1" for v in values)
                    assert any(v["message"] == "command" for v in values)
                    assert [v["progress"] for v in values] == sorted({v["progress"] for v in values})
                finally:
                    process.stdin.close()
                    process.wait(timeout=5)
            print("MCP initialize, tool list and structured reply verified against a fake broker")


if __name__ == "__main__":
    run(sys.argv[1])
