from uuid import uuid4
from datetime import datetime
from pydantic import BaseModel, Field

class BaseEvent(BaseModel):
   event_id: str = Field(default_factory=lambda: str(uuid4()))
   event_type: str
   source: str
   occurred_at: datetime = Field(default_factory=datetime.now())
   schema_version: str = Field(default="1.0")

