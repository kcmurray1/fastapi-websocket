from contextlib import asynccontextmanager
from typing import Any


from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ValidationError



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
async def send_message(subscriber_id: str, body: OutboundEnvelope) -> dict[str, Any]:
    delivered = await manager.send_to(subscriber_id, body.model_dump())
    if delivered == 0:
        raise HTTPException(status_code=404, detail="No active connections for subscriber")
    return {
        "subscriber_id": subscriber_id,
        "type": body.type,
        "task_id": body.task_id,
        "delivered_sessions": delivered,
    }

@app.websocket("/ws/{subscriber_id}")
async def ws_endpoint(ws: WebSocket, subscriber_id: str) -> None:
    session = await manager.connect(subscriber_id, ws)
    await manager.send_to(
        subscriber_id,
        SystemEnvelope(text=f"connected ({session.connection_id})").model_dump(),
    )
    try:
        while True:
            raw_incoming = await ws.receive_json()
            try:
                envelope = any_envelope_adapter.validate_python(raw_incoming)
            except ValidationError as exc:
                err = ErrorEnvelope(text=f"invalid envelope: {exc.errors()[0]['msg']}")
                await manager.send_to(subscriber_id, err.model_dump())
                continue

            # Replace with DB persistence / GUI fan-out / agent state update
            ack = ReplyAckEnvelope(
                from_connection=session.connection_id,
                echo=envelope.model_dump(),
            )
            await manager.send_to(subscriber_id, ack.model_dump())
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(subscriber_id, session.connection_id)