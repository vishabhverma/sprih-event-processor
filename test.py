import pytest
import time
import asyncio
import logging
import workers
from httpx import AsyncClient, ASGITransport
from unittest.mock import patch, MagicMock
from main import app, queues, EventType
from workers import notification_worker

logger = logging.getLogger(__name__)

@pytest.mark.asyncio
async def test_event_routing_to_correct_queue():
    """
    Verify events are added to the CORRECT queue based on type.
    """

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
                
        for q in queues.values():
            while not q.empty():
                q.get_nowait()

        sms_payload = {
            "eventType": "SMS",
            "payload": {
                "phoneNumber": "+911234567890",
                "message": "Direct routing test"
            },
            "callbackUrl": "https://httpbin.org/post"
        }
        response = await ac.post("/api/events", json=sms_payload)

        assert response.status_code == 200
        assert queues[EventType.SMS].qsize() == 1, f"Expected SMS queue to have 1 event, found {queues[EventType.SMS].qsize()}"
        assert queues[EventType.EMAIL].qsize() == 0, f"Expected EMAIL queue to be empty, found {queues[EventType.EMAIL].qsize()}"
        assert queues[EventType.PUSH].qsize() == 0, f"Expected PUSH queue to be empty, found {queues[EventType.PUSH].qsize()}"

        event_id, event_data = queues[EventType.SMS].get_nowait()
        assert event_data.eventType == EventType.SMS, f"Expected event type SMS, found {event_data.eventType}"
        assert event_data.payload["message"] == "Direct routing test", f"Expected message 'Direct routing test', found {event_data.payload['message']}"

        queues[EventType.SMS].task_done()
        

@pytest.mark.asyncio
async def test_queue_routing_and_fifo_order():
    """
    Ensuring the correcrt FIFO order is maintained within the correct queue when multiple events are sent.
    """
    
    transport = ASGITransport(app=app)   
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        
        target_queue = queues[EventType.EMAIL]
        while not target_queue.empty():
            target_queue.get_nowait()

        messages = ["Message Alpha", "Message Beta", "Message Gamma"]
        
        for msg in messages:
            await ac.post("/api/events", json={
                "eventType": "EMAIL",
                "payload": {
                    "recipient": "test@example.com",
                    "message": msg
                },
                "callbackUrl": "https://httpbin.org/post"
            })
        assert target_queue.qsize() == 3, f"Expected EMAIL queue to have 3 events, found {target_queue.qsize()}"
        assert queues[EventType.SMS].qsize() == 0, f"Expected SMS queue to be empty, found {queues[EventType.SMS].qsize()}"
        assert queues[EventType.PUSH].qsize() == 0, f"Expected PUSH queue to be empty, found {queues[EventType.PUSH].qsize()}"

        for expected_msg in messages:
            
            _, event_data = target_queue.get_nowait()
            actual_msg = event_data.payload["message"]
            
            assert actual_msg == expected_msg, f"Expected {expected_msg} but got {actual_msg}"
            logger.info("Verified: %s is in the correct position.", actual_msg)
            target_queue.task_done()


@pytest.mark.asyncio
async def test_all_processing_delays():
    """
    Requirement: Verify EMAIL (5s), SMS (3s), and PUSH (2s) delays.
    """
    transport = ASGITransport(app=app)
    
    test_params = [
        (EventType.EMAIL, 5),
        (EventType.SMS, 3),
        (EventType.PUSH, 2)
    ]

    VALID_PAYLOADS = {
        EventType.EMAIL: {"recipient": "test@example.com", "message": "Hello Email"},
        EventType.SMS: {"phoneNumber": "+1234567890", "message": "Hello SMS"},
        EventType.PUSH: {"deviceId": "device-123", "message": "Hello Push"}
    }

    with patch("workers.send_callback", new_callable=MagicMock) as mock_cb:
        mock_cb.return_value = asyncio.Future()
        mock_cb.return_value.set_result(None)

        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            for e_type, expected_delay in test_params:
                
                while not queues[e_type].empty():
                    queues[e_type].get_nowait()

                worker_task = asyncio.create_task(notification_worker(e_type))
                try:
                    response = await ac.post("/api/events", json={
                        "eventType": e_type.value,
                        "payload": VALID_PAYLOADS[e_type],
                        "callbackUrl": "http://mock-callback.com"
                    })

                    assert response.status_code == 200, f"API rejected {e_type}: {response.text}"

                    start_time = time.perf_counter()
                    await asyncio.wait_for(queues[e_type].join(), timeout=expected_delay + 1.0)
                    duration = time.perf_counter() - start_time
                    
                    logger.info(
                        "Testing %s: Measured %.2fs (Expected %ss)",
                        e_type,
                        duration,
                        expected_delay,
                    )
                    assert duration >= expected_delay, f"{e_type} processed too fast!"
                    assert duration < expected_delay + 0.8, f"{e_type} had unexpected overhead!"

                finally:
                    worker_task.cancel()
                    try:
                        await worker_task
                    except asyncio.CancelledError:
                        pass


@pytest.mark.asyncio
async def test_random_failure_handling():
    """
    Simulate the 10% random failure in processing and verify that 
    the callback is sent with status "FAILED" and appropriate error message.
    """
    e_type = EventType.PUSH
    
    workers.queues[e_type] = asyncio.Queue() 
    
    with patch("random.random", return_value=0.05), \
         patch("workers.send_callback", new_callable=MagicMock) as mock_cb:
        
        mock_cb.return_value = asyncio.Future()
        mock_cb.return_value.set_result(None)

        worker_task = asyncio.create_task(workers.notification_worker(e_type))

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            
            await ac.post("/api/events", json={
                "eventType": "PUSH",
                "payload": {
                    "deviceId": "test-device",
                    "message": "failure-test"
                },
                "callbackUrl": "http://mock.com"
            })

            await asyncio.wait_for(workers.queues[e_type].join(), timeout=4.0)
            
            args, _ = mock_cb.call_args
            callback_payload = args[1]
            
            assert callback_payload.status == "FAILED"
            assert callback_payload.errorMessage == "Simulated processing failure"
            logger.info(
                "Failure logic verified: Status is %s",
                callback_payload.status,
            )

        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_api_accepts_and_parses_valid_payload():
    """
    Validate POST /api/events correctly accepts and parses valid payloads.
    """
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        payload = {
            "eventType": "EMAIL",
            "payload": {
                "recipient": "parse-test@example.com",
                "message": "Parsing check"
            },
            "callbackUrl": "http://callback.com/status"
        }
        response = await ac.post("/api/events", json=payload)
        
        assert response.status_code == 200
        data = response.json()
        assert "eventId" in data
        assert data["message"] == "Event accepted for processing."


@pytest.mark.asyncio
async def test_api_rejects_invalid_requests():
    """
    Validate incorrect requests (missing fields, wrong type, invalid payloads) 
    return appropriate HTTP error responses (400 or 422).
    """
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        
        res_missing = await ac.post("/api/events", json={
            "eventType": "EMAIL",
            "payload": {"message": "missing recipient"},
            "callbackUrl": "http://test.com"
        })
        assert res_missing.status_code == 400

        res_wrong_type = await ac.post("/api/events", json={
            "eventType": "CARRIER_PIGEON",
            "payload": {"msg": "hi"},
            "callbackUrl": "http://test.com"
        })
        assert res_wrong_type.status_code == 422

        res_invalid_payload = await ac.post("/api/events", json={
            "eventType": "SMS",
            "payload": {"phoneNumber": "abc-invalid", "message": "hi"},
            "callbackUrl": "http://test.com"
        })
        assert res_invalid_payload.status_code == 400


@pytest.mark.asyncio
async def test_callback_attempt_mocked():
    """
    Mock the callback URL HTTP request to test if the system 
    attempts to send the callback correctly.
    """
    e_type = EventType.PUSH
    
    workers.queues[e_type] = asyncio.Queue() 

    with patch("workers.send_callback") as mock_callback:
        mock_callback.return_value = asyncio.Future()
        mock_callback.return_value.set_result(None)

        worker_task = asyncio.create_task(workers.notification_worker(e_type))

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            await ac.post("/api/events", json={
                "eventType": "PUSH",
                "payload": {"deviceId": "mock-dev", "message": "test"},
                "callbackUrl": "http://mock-client.com/api"
            })

            await asyncio.wait_for(workers.queues[e_type].join(), timeout=3.0)

            assert mock_callback.called
            
            args, _ = mock_callback.call_args
            target_url = args[0]
            assert target_url == "http://mock-client.com/api"

        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass