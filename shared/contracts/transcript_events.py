from typing import Literal, Optional
from shared.contracts.base import BaseEvent

TranscriptEventType=Literal["telephony.transcript.pending",
                            "telephony.transcript.ready",
                            "telephony.transcript.failed"]

# class TranscriptRequested(BaseEvent):
#     event_type = Literal["telephony.transcript.requested"] = "telephony.transcript.requested"
#     entry_id: Optional[str]
#     recording_id: str

class TranscriptStateChangedEvent(BaseEvent):
    event_type: TranscriptEventType = "telephony.transcript.pending"
    source: Literal["telephony"] = "telephony"

    state: Literal["pending", "ready", "failed"] = "pending"
    entry_id: str | None = None
    recording_id: str
    transcript: Optional[str]
    error_message: Optional[str]