from contextlib import asynccontextmanager
from typing import Any


from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel



from connection_manager import manager
from protocol import (
    ErrorEnvelope,
    OutboundEnvelope,
    ReplyAckEnvelope,
    SystemEnvelope,
    any_envelope_adapter,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        yield
    finally:
        await manager.close_all()


app = FastAPI(lifespan=lifespan)


class OutboundMessage(BaseModel):
    text: str
    event: str = "message"


@app.post("/send/{subscriber_id}")
async def send_message(subscriber_id: str, body: OutboundMessage) -> dict[str, Any]:
    delivered = await manager.send_to(
        subscriber_id,
        {"type": body.event, "to": subscriber_id, "text": body.text},
    )
    if delivered == 0:
        raise HTTPException(status_code=404, detail="No active connections for subscriber")
    return {"subscriber_id": subscriber_id, "delivered_sessions": delivered}


@app.websocket("/ws/{subscriber_id}")
async def ws_endpoint(ws: WebSocket, subscriber_id: str) -> None:
    session = await manager.connect(subscriber_id, ws)
    await manager.send_to(
        subscriber_id,
        {"type": "system", "text": f"connected ({session.connection_id})"},
    )
    try:
        while True:
            incoming = await ws.receive_json()
            # Replace this echo with your DB persistence / agent dispatch
            await manager.send_to(
                subscriber_id,
                {
                    "type": "reply_ack",
                    "from_connection": session.connection_id,
                    "echo": incoming,
                },
            )
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(subscriber_id, session.connection_id)