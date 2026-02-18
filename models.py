from pydantic import BaseModel, EmailStr, Field
from typing import Dict, Any, Optional
from datetime import datetime
from enum import Enum

class EventType(str, Enum):
    EMAIL = "EMAIL"
    SMS = "SMS"
    PUSH = "PUSH"

class EmailPayload(BaseModel):
    recipient: EmailStr
    message: str
    
class SMSPayload(BaseModel):
    phoneNumber: str = Field(pattern=r"^\+?[1-9]\d{1,14}$")
    message: str

class PushPayload(BaseModel):
    deviceId: str
    message: str

class EventRequest(BaseModel):
    eventType: EventType
    payload: Dict[str, Any] 
    callbackUrl: str

    def get_validated_payload(self):
        """Manually triggers validation based on the eventType."""
        if self.eventType == EventType.EMAIL:
            return EmailPayload(**self.payload)
        elif self.eventType == EventType.SMS:
            return SMSPayload(**self.payload)
        elif self.eventType == EventType.PUSH:
            return PushPayload(**self.payload)
        return self.payload

class CallbackPayload(BaseModel):
    eventId: str
    status: str
    eventType: EventType
    processedAt: datetime
    errorMessage: Optional[str] = None