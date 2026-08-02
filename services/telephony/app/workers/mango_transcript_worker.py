import json, os, httpx, sys 

from httpx_retries import RetryTransport, Retry
from confluent_kafka import Consumer, KafkaException, KafkaError
from app.db.db_handler import engine
from services.telephony.app.db.db_models import TranscriptState

from app.providers.mango_provider import MangoProvider

from shared.kafka.topics import SystemTopics
from shared.kafka.kafka_producer import KafkaProducerClient

from shared.contracts.transcript_events import TranscriptStateChangedEvent

from sqlmodel import Session

kafka_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'transcript',
    'auto.offset.reset': 'earliest'
}

topics = [
    SystemTopics.MANGO_RECORD_ADDED_EVENTS.value
]

# Retry Policy
retry = Retry(total=5, total_timeout=30)
transport = RetryTransport(retry=retry)

mango_provider = MangoProvider(VPBX_API_KEY=os.getenv("VPBX_API_KEY"),
                               VPBX_API_SALT=os.getenv("VPBX_API_SALT"),
                               VPBX_TRANSCRIPTS_URL=os.getenv("VPBX_TRANSCRIPTS_URL"))

class MangoTranscriptWorker():
    def __init__(self):
        self.consumer = Consumer(kafka_config)
        self.producer = KafkaProducerClient(kafka_config)
        self.handlers = {
            SystemTopics.MANGO_RECORD_ADDED_EVENTS.value: self.handle_transcript_event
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
    
    def handle_transcript_event(self, session, payload: str = None) -> None:
        json_payload = json.loads(payload)
        recording_id = json_payload["recording_id"]
        response = self.request_transcript(recording_id)

        data = response.get("data") or []

        try:
            if response.get("result") == 1000 and data:
                transcript_item = data[0]
                phrases = transcript_item.get("phrases")

                transcript_state_changed = TranscriptStateChangedEvent(event_type="telephony.transcript.ready",
                                                                state=TranscriptState.READY,
                                                                transcript=phrases,
                                                                recording_id=recording_id
                                                                )
                self.producer.produce_event(SystemTopics.TELEPHONY_TRANSCRIPT_EVENTS.value, value=transcript_state_changed)
            else:
                transcript_state_changed = TranscriptStateChangedEvent(event_type="telephony.transcript.pending",
                                                                state=TranscriptState.PENDING,
                                                                recording_id=recording_id
                                                                )
                
                self.producer.produce_event(SystemTopics.TELEPHONY_TRANSCRIPT_EVENTS.value, value=transcript_state_changed)
        except:
                transcript_state_changed = TranscriptStateChangedEvent(event_type="telephony.transcript.failed",
                                                                state=TranscriptState.FAILED,
                                                                recording_id=recording_id,
                                                                error_message=response.get("result")
                                                                )
                self.producer.produce_event(SystemTopics.TELEPHONY_TRANSCRIPT_EVENTS.value, value=transcript_state_changed)
 

    # HTTP request to Mango API
    def request_transcript(self, recording_id: str) -> dict:

        if not mango_provider.vpbx_api_key or not mango_provider.vpbx_api_salt or not mango_provider.vpbx_transcripts_url:
            raise RuntimeError("Mango API variables are not configured")
        
        if json.dumps([recording_id]):
            payload = {
                "recording_id": json.dumps([recording_id], ensure_ascii=False)
            }

        signed_payload = mango_provider.mango_sign_payload(payload)

        with httpx.Client(transport=transport, timeout=20) as client:  
            response=client.post(
                mango_provider.vpbx_transcripts_url,
                signed_payload
            )

            response.raise_for_status()
            return response.json()