from typing import Annotated, Literal, Union
from pydantic import BaseModel, Field, TypeAdapter


class TaskEnvelope(BaseModel):
    type: Literal["task"]
    task_id: str
    text: str


class CancelEnvelope(BaseModel):
    type: Literal["cancel"]
    task_id: str


class DeltaEnvelope(BaseModel):
    type: Literal["delta"]
    task_id: str
    seq: int
    text: str


class ResultEnvelope(BaseModel):
    type: Literal["result"]
    task_id: str
    summary: str


class ErrorEnvelope(BaseModel):
    type: Literal["error"]
    task_id: str | None = None
    text: str


class SystemEnvelope(BaseModel):
    type: Literal["system"]
    text: str


class ReplyAckEnvelope(BaseModel):
    type: Literal["reply_ack"]
    from_connection: str
    echo: dict


OutboundEnvelope = Annotated[
    Union[TaskEnvelope, CancelEnvelope],
    Field(discriminator="type"),
]

InboundAgentEnvelope = Annotated[
    Union[DeltaEnvelope, ResultEnvelope, ErrorEnvelope],
    Field(discriminator="type"),
]

AnyEnvelope = Annotated[
    Union[
        TaskEnvelope,
        CancelEnvelope,
        DeltaEnvelope,
        ResultEnvelope,
        ErrorEnvelope,
        SystemEnvelope,
        ReplyAckEnvelope,
    ],
    Field(discriminator="type"),
]

any_envelope_adapter = TypeAdapter(AnyEnvelope)