from fastapi import APIRouter, Form

from shared.kafka.kafka_producer import produce_event
from app.providers.mango_provider import MangoProvider

from dotenv import load_dotenv
from fastapi import HTTPException
from hashlib import sha256

import os, hmac

load_dotenv()

mango_router = APIRouter(
    # prefix="/mango",
    tags=['Mango Integration']
)

mango_provider = MangoProvider(VPBX_API_KEY=os.getenv("VPBX_API_KEY"), VPBX_API_SALT=os.getenv("VPBX_API_SALT"))

@mango_router.post("/events/call/")
async def mango_recieve_call(vpbx_api_key: str = Form(...),
                             sign: str = Form(...),
                             raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)
    produce_event("mango.events.call", validated_payload)

@mango_router.post("/events/summary/")
async def mango_recieve_recording_summary(vpbx_api_key: str = Form(...),
                                          sign: str = Form(...),
                                          raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)
    produce_event("mango.events.summary", validated_payload)

@mango_router.post("/events/record/added/")
async def mango_recieve_recording(vpbx_api_key: str = Form(...),
                                  sign: str = Form(...),
                                  raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)

    # Запись звонка добавлена
    produce_event("mango.events.record.added", validated_payload)