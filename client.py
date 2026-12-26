import asyncio
import json
import sys
import websockets


async def run(subscriber_id: str) -> None:
    uri = f"ws://127.0.0.1:8003/ws/{subscriber_id}"
    async with websockets.connect(uri) as ws:
        print(f"Connected as {subscriber_id}. Type JSON or plain text and press Enter.")

        async def receiver() -> None:
            async for raw in ws:
                print(f"\n[{subscriber_id} <-] {raw}")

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
                await ws.send(json.dumps({"text": text}))
        finally:
            recv_task.cancel()


if __name__ == "__main__":
    sub = sys.argv[1] if len(sys.argv) > 1 else "sub_a"
    asyncio.run(run(sub))