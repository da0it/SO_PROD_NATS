from typing import Literal
from base import BaseEvent

TranscriptEventType=Literal["telephony.transcript.requested",
                            "telephony.transcript.ready",
                            "telephony.transcript.failed"]


class TranscriptStateChangedEvent(BaseEvent):
    event_type: Literal["telephony.transcript.ready"] = "telephony.transcript.requested"
    source: Literal["telephony"] = "telephony"

    entry_id: str
    recording_id: str
    transcript: str