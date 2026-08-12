from shared.contracts.base import BaseEvent
from shared.contracts.intents import CallPurpose
from pydantic import Field
from uuid import uuid4
from typing import Any


class InternalTicketEvent(BaseEvent):
    id: str = Field(default_factory=lambda: str(uuid4()))
    summary: dict[Any, str]
    intent_id: CallPurpose = Field(default=CallPurpose.OTHER)
    entry_result: str | None = None
