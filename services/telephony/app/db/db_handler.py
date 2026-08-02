from typing import Annotated, Any
from datetime import datetime, timezone

import os

from fastapi import Depends
from sqlmodel import Session, SQLModel, create_engine, select

from services.telephony.app.db.db_models import MangoCalls, AiAnalysisState, MangoCallsUpdateData, RecordingState
from shared.contracts.telephony_events import TelephonyEvents
from shared.contracts.transcript_events import TranscriptStateChangedEvent

engine = create_engine(os.getenv('SQLALCHEMY_TELEFONY_DATABASE_URL'))

def get_session():
    with Session(engine) as session:
        yield session

SessionDep = Annotated[Session, Depends(get_session)]

def create_db_and_tables():
    SQLModel.metadata.create_all(engine)

class CallNotFoundForRecording(Exception):
    pass

class CallNotFoundForTranscription(Exception):
    pass



def get_call_by_sip_call_id(sip_call_id: str, session: SessionDep) -> MangoCalls | None:
    return session.exec(
        select(MangoCalls).where(
            MangoCalls.sip_call_id == sip_call_id
        )
    ).one_or_none()

def get_call_by_entry_id(entry_id: str, session: SessionDep) -> MangoCalls | None:
    return session.exec(
        select(MangoCalls).where(
            MangoCalls.entry_id == entry_id
        )
    ).one_or_none()

def get_call_by_recording_id(recording_id: str, session: SessionDep) -> MangoCalls | None:
    return session.exec(
        select(MangoCalls).where(
            MangoCalls.recording_id == recording_id
        )
    ).one_or_none()

# Helper Function To Extract new data from event

def build_update_data(call: MangoCalls, event: TelephonyEvents) -> MangoCallsUpdateData:
    update = {}

    event_data = event.model_dump(exclude_unset=True)

    for field_name, new_value in event_data.items():
        if hasattr(call, field_name):
            old_value = getattr(call, field_name)
            if old_value != new_value:
                update[field_name] = new_value

    return MangoCallsUpdateData(**update)

##
## CALL EVENT RELATED FUNCTIONS
##

def handle_call_event_bd(event: TelephonyEvents, session: SessionDep):
    call = get_call_by_entry_id(event.entry_id, session)
    if call is not None:
       update_data = build_update_data(call, event)
       return update_existing_call_db(call, update_data, session)
    else: 
        new_call = MangoCalls(id=None,
                              entry_id=event.entry_id,
                              sip_call_id=event.sip_call_id,
                              created_at=None
                              )
        return create_call_db(new_call, session)

def create_call_db(call: MangoCalls,
                   session: SessionDep
                   ) -> MangoCalls:
    session.add(call)
    session.commit()
    session.refresh(call)
    
    return call

def update_existing_call_db(call: MangoCalls,
                            update_data: MangoCallsUpdateData,
                            session: SessionDep
                            ) -> MangoCalls:
    changes = update_data.model_dump(exclude_unset=True)

    for field_name, new_value in changes.items():
        old_value = getattr(call, field_name, None)

        if old_value != new_value:
            setattr(call, field_name, new_value)
    
    call.updated_at = datetime.now(timezone.utc)

    session.add(call)
    session.commit()
    session.refresh(call)
    
    return call

def handle_summary_event_db(payload: dict[str, Any] | None,
                            session: SessionDep) -> MangoCalls:
    db_call = get_call_by_entry_id(payload["entry_id"], session)
    if db_call is not None: 
        try:
            call_final_state = payload["entry_result"]
            update_data = MangoCallsUpdateData(entry_result=call_final_state)
            update_existing_call_db(db_call, update_data, session)

        except Exception:
            raise
    return db_call

##
## RECORDING EVENTS RELATED FUNCTIONS
##

def handle_record_added_event_db(payload: dict[str, Any], session: SessionDep) -> MangoCalls:
    db_call = get_call_by_entry_id(payload["entry_id"], session)

    if db_call is None:
        raise CallNotFoundForRecording
    
    try:
        update_data = MangoCallsUpdateData(recording_state=RecordingState.READY.value, 
                                           recording_id=payload["recording_id"]
                                           )
        updated_call = update_existing_call_db(db_call, update_data, session)
    except Exception as e:
        raise print(e)
    
    return updated_call

##
## TRANSCRIPT RELATED FUNCTIONS
##

def handle_transcript_state_event_db(transcript_event: TranscriptStateChangedEvent,
                                     session: SessionDep
                                     ) -> MangoCalls:
    db_call = get_call_by_recording_id(transcript_event.recording_id, session)

    if db_call is None:
        raise CallNotFoundForRecording
    try:
        update_data = build_update_data(db_call, transcript_event)
        updated_call = update_existing_call_db(db_call, update_data, session)
    except Exception as e:
        raise print(e)
    
    return updated_call

## 
## AI ANALYSIS STATE
##

def update_ai_analysis_state_db(payload: dict[str, Any], session: SessionDep) -> MangoCalls:
    db_call = get_call_by_entry_id(payload["entry_id"], session)

    if db_call is None:
        raise CallNotFoundForRecording
    
    db_call.ai_analysis_state = AiAnalysisState(payload["state"])

    session.add(db_call)
    session.commit()
    session.refresh(db_call)

    return db_call