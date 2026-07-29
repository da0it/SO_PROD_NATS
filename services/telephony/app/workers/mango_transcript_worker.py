import json, hashlib, os, httpx, sys 

from httpx_retries import RetryTransport, Retry
from confluent_kafka import Consumer, KafkaException, KafkaError
from shared.kafka.topics import SystemTopics
from app.db.db_handler import (get_call_by_entry_id,
                               update_existing_call_db, 
                               engine)
from app.db.db_models import TranscriptState

from app.providers.mango_provider import MangoProvider
from shared.kafka.kafka_producer import KafkaProducerClient

from sqlmodel import Session

kafka_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'telephony',
    'auto.offset.reset': 'earliest'
}

topics = [
    SystemTopics.TELEPHONY_TRANSCRIPT_EVENTS
]

# Retry Policy
retry = Retry(total=5, total_timeout=30)
transport = RetryTransport(retry=retry)

mango_provider = MangoProvider(VPBX_API_KEY=os.getenv("VPBX_API_KEY"),
                               VPBX_API_SALT=os.getenv("VPBX_API_SALT"),
                               VPBX_TRANSCRIPTS_URL=os.getenv("MANGO_TRANSCRIPTS_URL"))

class MangoTranscriptWorker():
    def __init__(self):
        self.consumer = Consumer(kafka_config)
        self.producer = KafkaProducerClient(kafka_config)
        self.handlers = {
            SystemTopics.TELEPHONY_TRANSCRIPT_EVENTS.value: self.handle_transcript_event
        }
    
    def main_loop(self):
        try:
            self.consumer.subscribe(topics)

            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None: continue
                if msg.error(): 
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                            sys.stderr.write('%% %s [%d] reached end at offset %d\n' %
                                            (msg.topic(), msg.partition(), msg.offset()))
                    elif msg.error():
                        raise KafkaException(msg.error())
                else:
                    with Session(engine) as session:
                        topic = msg.topic()
                        raw_payload = msg.value().decode("utf-8")
                        handler = self.handlers[topic]
                        handler(session, raw_payload)
                        pass
                    
        except KeyboardInterrupt:
            pass
        finally:
            self.consumer.close() 
    
    def handle_transcript_event(self, session, payload: str = None):
        json_payload = json.loads(payload)
        response = self.request_transcript(json_payload["recording_id"])
        tried_to_update = 0
        if response.get("result") == 1000 and response.get("data"):
            call = get_call_by_entry_id(json_payload['entry_id'],session)
            
            update_existing_call_db(call,
                                    session,
                                    payload=None,
                                    params={"transcript_state": TranscriptState.READY.value},
                    )
            
        else:
            update_existing_call_db(call,
                                    session,
                                    payload=None,
                                    params={"transcript_state": TranscriptState.FAILED.value},
                )

        
        self.producer.produce_event(topic="mango.events.transcript.state", value=response)
 
    def request_transcript(self, recording_id: str) -> dict:

        if not mango_provider.vpbx_api_key or not mango_provider.vpbx_api_salt or not mango_provider.vpbx_transcripts_url:
            raise RuntimeError("Mango API variables are not configured")
        
        if json.dumps([recording_id]):
            payload = {
                "recording_id": json.dumps([recording_id], ensure_ascii=False)
            }

        raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

        signed_payload = mango_provider.mango_sign_payload(raw_json)

        with httpx.Client(transport=transport, timeout=20) as client:  
            response=client.post(
                mango_provider.vpbx_transcripts_url,
                signed_payload
            )

            response.raise_for_status()
            return response.json()