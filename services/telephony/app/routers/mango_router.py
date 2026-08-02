from fastapi import APIRouter, Form

from services.telephony.app.providers.mango_provider import MangoProvider
from shared.kafka.kafka_producer import KafkaProducerClient
from shared.kafka.topics import SystemTopics

from dotenv import load_dotenv

import os

load_dotenv()

mango_router = APIRouter(
    # prefix="/mango",
    tags=['Mango Integration']
)

kafka_producer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'telephony'
}

mango_provider = MangoProvider(VPBX_API_KEY=os.getenv("VPBX_API_KEY"), VPBX_API_SALT=os.getenv("VPBX_API_SALT"))
mango_producer = KafkaProducerClient(kafka_producer_config)

@mango_router.post("/events/call/")
async def mango_recieve_call(vpbx_api_key: str = Form(...),
                             sign: str = Form(...),
                             raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)
    mango_producer.produce_event(SystemTopics.MANGO_CALL_EVENTS.value, validated_payload)

@mango_router.post("/events/summary/")
async def mango_recieve_recording_summary(vpbx_api_key: str = Form(...),
                                          sign: str = Form(...),
                                          raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)
    mango_producer.produce_event(SystemTopics.MANGO_SUMMARY_EVENTS.value, validated_payload)

@mango_router.post("/events/record/added/")
async def mango_recieve_recording(vpbx_api_key: str = Form(...),
                                  sign: str = Form(...),
                                  raw_json: str = Form(..., alias="json")):
    validated_payload = mango_provider.mango_validate_request(vpbx_api_key, sign, raw_json)
    mango_producer.produce_event(SystemTopics.MANGO_RECORD_ADDED_EVENTS.value, validated_payload)