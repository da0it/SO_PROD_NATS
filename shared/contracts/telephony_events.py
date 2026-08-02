from typing import Literal
from shared.contracts.base import BaseEvent
from pydantic import Field
from datetime import datetime

TelephonyEventType = Literal["telephony.call.recieved"]
RecordingEventType = Literal["telephony.record.added"]

class TelephonyEvents(BaseEvent):
    event_type: TelephonyEventType = "telephony.call.recieved"
    source: Literal["telephony"] = "telephony"

    entry_id: str
    sip_call_id: str
    timestamp: int

class RecordingEvents(BaseEvent):
    event_type: RecordingEventType = "telephony.record.added"
    source: Literal["telephony"] = "telephony"

    user_id: str
    entry_id: str
    recording_id: str = Field(default=None)
    timestamp: datetime = Field(default_factory=datetime.now())