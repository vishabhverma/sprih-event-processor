import uuid
import asyncio
import logging
from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager
from models import EventRequest, EventType
from workers import queues, notification_worker
from pydantic import ValidationError

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    #Starting the 3 background workers
    worker_tasks = []
    for e_type in EventType:
        task = asyncio.create_task(notification_worker(e_type))
        worker_tasks.append(task)
    
    logger.info("Server started")

    yield #Server runs here
    
    # Shutdown sequence
    logger.info("Finishing remaining tasks in queues")
    # Wait for queues to clear
    await asyncio.gather(*(q.join() for q in queues.values()))
    
    # Cancel workers
    for task in worker_tasks:
        task.cancel()
        
    await asyncio.gather(*worker_tasks, return_exceptions=True)
    logger.info("All queues cleared and workers stopped")

app = FastAPI(lifespan=lifespan)

@app.post("/api/events")
async def create_event(request: EventRequest):

    #Validating payload based on event type. 
    try:
        request.get_validated_payload()
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=e.errors())
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid payload for event type")
    
    event_id = f"e{uuid.uuid4().hex[:6]}"

    logger.info("Received %s (%s)", request.eventType, event_id)
    
    # Drop the request into the specific queue
    await queues[request.eventType].put((event_id, request))
    
    return {
        "eventId": event_id,
        "message": "Event accepted for processing."
    }