import asyncio
import random
import logging
import httpx
from datetime import datetime, timezone
from models import EventType, CallbackPayload

logger = logging.getLogger(__name__)

# Separate FIFO Queues
queues = {
    EventType.EMAIL: asyncio.Queue(),
    EventType.SMS: asyncio.Queue(),
    EventType.PUSH: asyncio.Queue()
}

DELAYS = {
    EventType.EMAIL: 5,
    EventType.SMS: 3,
    EventType.PUSH: 2
}

async def send_callback(url: str, payload: CallbackPayload):
    async with httpx.AsyncClient() as client:
        try:
            data = payload.model_dump()
            
            data['processedAt'] = payload.processedAt.strftime("%Y-%m-%dT%H:%M:%SZ")
            
            logger.info("Posting result to %s", url)
            await client.post(url, json=data)
        except Exception as e:
            logger.exception("Callback failed for %s: %s", payload.eventId, e)
            
async def notification_worker(event_type: EventType):
    logger.info("Worker for %s started.", event_type)
    
    while True:
        # Pick next event from the queue
        event_data = await queues[event_type].get() 
        event_id, request = event_data
        
        logger.info("WORKER-%s: Picked %s from queue", event_type, event_id)
        
        try:
            await asyncio.sleep(DELAYS[event_type])
            # 10% random failure simulation
            status = "COMPLETED"
            error_msg = None
            if random.random() < 0.10:
                status = "FAILED"
                error_msg = "Simulated processing failure"

            callback_data = CallbackPayload(
                eventId=event_id,
                status=status,
                eventType=event_type,
                processedAt=datetime.now(timezone.utc),
                errorMessage=error_msg
            )

            # Trigger callback
            logger.info("WORKER-%s: %s %s. Triggering callback", event_type, event_id, status)
            await send_callback(request.callbackUrl, callback_data)
            
            status = "CALLBACK_SENT"
            logger.info("WORKER-%s: %s %s. Callback sent", event_type, event_id, status)

        except Exception as e:
            logger.exception("WORKER-%s: Error processing %s: %s", event_type, event_id, e)
        finally:
            queues[event_type].task_done()