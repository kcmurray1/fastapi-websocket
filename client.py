import asyncio
import json
import sys
from uuid import uuid4

import websockets
from pydantic import ValidationError

from protocol import CancelEnvelope, TaskEnvelope, any_envelope_adapter


async def run(subscriber_id: str) -> None:
    uri = f"ws://127.0.0.1:8003/ws/{subscriber_id}"
    active_task_id: str | None = None

    async with websockets.connect(uri) as ws:
        print(f"Connected as {subscriber_id}. Enter prompt text, or '/cancel <task_id>'.")

        async def receiver() -> None:
            nonlocal active_task_id
            async for raw in ws:
                try:
                    # ensure msg follows envelop schema
                    msg = any_envelope_adapter.validate_json(raw)
                except ValidationError:
                    print(f"\n[{subscriber_id} <- raw] {raw}")
                    continue

                match msg.type:
                    case "task":
                        active_task_id = msg.task_id
                        print(f"\n[{subscriber_id} TASK {msg.task_id}] {msg.text}")
                    case "cancel":
                        print(f"\n[{subscriber_id} CANCEL {msg.task_id}]")
                        if active_task_id == msg.task_id:
                            active_task_id = None
                    case "delta":
                        print(f"\n[{subscriber_id} DELTA #{msg.seq} {msg.task_id}] {msg.text}")
                    case "result":
                        active_task_id = None
                        print(f"\n[{subscriber_id} RESULT {msg.task_id}] {msg.summary}")
                    case "error":
                        print(f"\n[{subscriber_id} ERROR] {msg.text}")
                    case "system" | "reply_ack":
                        print(f"\n[client: {subscriber_id} Type: {msg.type}] {msg.model_dump()}")

        recv_task = asyncio.create_task(receiver())
        try:
            loop = asyncio.get_running_loop()
            while True:
                line = await loop.run_in_executor(None, sys.stdin.readline)
                if not line:
                    break
                text = line.strip()
                if not text:
                    continue

                if text.startswith("/cancel"):
                    parts = text.split(maxsplit=1)
                    target_id = parts[1].strip() if len(parts) > 1 else active_task_id
                    if not target_id:
                        print("No task_id to cancel.")
                        continue
                    frame = CancelEnvelope(task_id=target_id)
                else:
                    task_id = f"task_{uuid4().hex[:8]}"
                    active_task_id = task_id
                    frame = TaskEnvelope(task_id=task_id, text=text)

                await ws.send(frame.model_dump_json())
        finally:
            recv_task.cancel()

if __name__ == "__main__":
    sub = sys.argv[1] if len(sys.argv) > 1 else "sub_a"
    asyncio.run(run(sub))