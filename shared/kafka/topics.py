from enum import Enum

class SystemTopics(str, Enum):
    MANGO_CALL_EVENTS = "mango.events.call"
    MANGO_CALL_RECORDING_EVENTS = "mango.events.call.recording"
    MANGO_SUMMARY_EVENTS = "mango.events.summary"
    MANGO_RECORD_ADDED_EVENTS = "mango.events.record.added"
    TELEPHONY_TRANSCRIPT_EVENTS = "telephony.transcript.events"
    AI_ANALYSIS_EVENTS = "ai.analysis.events"