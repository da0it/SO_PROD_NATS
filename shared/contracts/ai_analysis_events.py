from typing import Literal, Any
from datetime import timedelta, datetime
from pydantic import BaseModel, Field

from shared.contracts.base import BaseEvent

AiAnalysisEventType = Literal[
    "ai.analysis.pending",
    "ai.analysis.completed",
    "ai.analysis.failed",
    "ai.analysis.requested"
]

class AiProcessingMetadata(BaseModel):
    classification_duration: timedelta | None = None
    summary_duration: timedelta | None = None
    classifier_version: str | None = None
    summarizer_model: str | None = None
    processing_started_at: datetime = Field(default_factory=datetime.now())
    processing_finished_at: datetime = Field(default_factory=datetime.now())
    warnings: dict[str, Any] | None = None

class AiAnalysisEvent(BaseEvent):
    event_type: AiAnalysisEventType
    source: Literal["ai", "telephony"] = "ai"
    entry_id: str
    status: Literal["requested", "pending", "completed", "failed"]

class AiAnalysisRequestedEvent(AiAnalysisEvent):
    event_type: Literal["ai.analysis.requested"] = "ai.analysis.requested"
    source: Literal["telephony"] = "telephony"
    status: Literal["requested"] = "requested"

class AiAnalysisCompletedEvent(AiAnalysisEvent):
    event_type: Literal["ai.analysis.completed"] = "ai.analysis.completed"
    source: Literal['ai'] = "ai"
    status: Literal["completed"]

    classification_result: dict[str, Any]
    confidence: float | None = None
    llm_summary: dict[str, Any] | None = None
    metadata: AiProcessingMetadata | None = None


