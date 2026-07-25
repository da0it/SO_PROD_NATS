from typing import Literal

from shared.contracts.base import BaseEvent

AiAnalysisEventType = Literal[
    "ai.analysis.requested",
    "ai.analysis.completed",
    "ai.analysis.failed",
]

class AiAnalysisStateChangedEvent(BaseEvent):
    event_type: AiAnalysisEventType
    source: Literal["ai", "telephony"] = "ai"

    entry_id: str
    status: Literal["requested", "completed", "failed"]
