import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import logging
import os
import json
import time

from app.redis_client import PanopticonRedis
from app.ai_engine import PanopticonAIEngine
from app.kafka_producer import PanopticonProducer
from app.kafka_consumer import PanopticonConsumer

# Set up logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(title="Panopticon - Surveillance Control Room", version="1.0")

# Core components
redis_client = PanopticonRedis()
ai_engine = PanopticonAIEngine()
producer = PanopticonProducer()

# Active WebSocket connections
active_websockets = set()
event_loop = None

def consumer_callback(event_type: str, data: dict):
    """Callback triggered by Kafka Consumer thread to stream updates to UI WebSockets."""
    if event_loop and active_websockets:
        asyncio.run_coroutine_threadsafe(
            broadcast_to_websockets(event_type, data),
            event_loop
        )

# Initialize consumer and bridge producer
consumer = PanopticonConsumer(redis_client, ai_engine, server_callback=consumer_callback)
consumer.producer_instance = producer

async def broadcast_to_websockets(event_type: str, data: dict):
    payload = json.dumps({"type": event_type, "data": data})
    disconnected = []
    for ws in list(active_websockets):
        try:
            await ws.send_text(payload)
        except Exception as e:
            logger.warning(f"Error sending to websocket: {e}")
            disconnected.append(ws)
    for ws in disconnected:
        active_websockets.discard(ws)

# Models for REST Requests
class AnomalyRequest(BaseModel):
    suspect_id: str
    anomaly_type: str  # subversive_broadcast, impossible_travel, coordinated_meeting, protest_rsvp

class RateLimitTestRequest(BaseModel):
    suspect_id: str
    merchant: str = "Government Ration Dispensary"
    amount: float = 15.50

@app.on_event("startup")
def startup_event():
    global event_loop
    event_loop = asyncio.get_event_loop()
    
    logger.info("Resetting suspect database state in Redis...")
    try:
        # Delete suspect keys
        keys = redis_client.client.keys(f"{redis_client.PREFIX}*")
        for k in keys:
            redis_client.client.delete(k)
        
        # Clear rate limits and latest positions
        limit_keys = redis_client.client.keys("rate_limit:*")
        for l_k in limit_keys:
            redis_client.client.delete(l_k)
            
        gps_keys = redis_client.client.keys("gps:latest:*")
        for g_k in gps_keys:
            redis_client.client.delete(g_k)
            
        recent_keys = redis_client.client.keys("location:recent:*")
        for r_k in recent_keys:
            redis_client.client.delete(r_k)
            
        # Re-seed database
        redis_client.seed_suspects_if_empty()
        logger.info("Suspect database state successfully reset.")
    except Exception as e:
        logger.error(f"Failed to reset Redis state: {e}")
    
    logger.info("Starting Panopticon background services...")
    # Start producer simulation loop
    producer.start_simulation()
    # Start consumer ingestion loop
    consumer.start_consumer()
    logger.info("Panopticon services fully operational.")

@app.on_event("shutdown")
def shutdown_event():
    logger.info("Stopping Panopticon background services...")
    producer.stop_simulation()
    consumer.stop_consumer()
    logger.info("Panopticon services stopped.")

# REST API Endpoints
@app.get("/api/suspects")
def get_suspects():
    """Returns list of all tracked suspects and their current threat levels."""
    try:
        suspects = redis_client.get_all_suspects()
        return suspects
    except Exception as e:
        logger.error(f"Error fetching suspects: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/anomaly")
def trigger_anomaly(req: AnomalyRequest):
    """Manually triggers a simulated threat event."""
    if req.suspect_id not in producer.suspect_ids:
        raise HTTPException(status_code=400, detail="Invalid suspect ID")
    
    valid_anomalies = ["subversive_broadcast", "impossible_travel", "coordinated_meeting", "protest_rsvp"]
    if req.anomaly_type not in valid_anomalies:
        raise HTTPException(status_code=400, detail=f"Invalid anomaly type. Must be one of: {valid_anomalies}")
    
    try:
        # Trigger events in the simulator
        producer.trigger_anomaly(req.suspect_id, req.anomaly_type)
        return {"status": "success", "message": f"Anomaly {req.anomaly_type} triggered for {req.suspect_id}"}
    except Exception as e:
        logger.error(f"Failed to trigger anomaly: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/rate-limit-test")
def test_rate_limiting(req: RateLimitTestRequest):
    """Simulates a citizen attempting to make a purchase, passing through the Redis rate limiter."""
    if req.suspect_id not in producer.suspect_ids:
        raise HTTPException(status_code=400, detail="Invalid suspect ID")
        
    try:
        # Manually trigger a transaction event inside the simulator
        producer.trigger_finance(
            citizen_id=req.suspect_id, 
            amount=req.amount, 
            merchant=req.merchant
        )
        # Flush producer queue if local mock
        if not producer.kafka_active:
            consumer.poll_mock_queue()
            
        # Return current rate limit status
        profile = redis_client.get_suspect_by_id(req.suspect_id)
        limit_status = redis_client.rate_limit_action(req.suspect_id, "finance")
        return {
            "name": profile.get("name"),
            "threat_score": profile.get("threat_score"),
            "allowed": limit_status["allowed"],
            "max_requests": limit_status["max_requests"],
            "current_count": limit_status["current_count"]
        }
    except Exception as e:
        logger.error(f"Rate limit test failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# WebSockets Endpoint
@app.websocket("/api/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_websockets.add(websocket)
    logger.info(f"New dashboard client connected. Total clients: {len(active_websockets)}")
    
    # Send initial database state
    try:
        suspects = redis_client.get_all_suspects()
        await websocket.send_text(json.dumps({
            "type": "init_state",
            "data": {
                "suspects": suspects,
                "kafka_active": producer.kafka_active
            }
        }))
    except Exception as e:
        logger.error(f"Failed to send initial websocket state: {e}")

    try:
        while True:
            # We don't expect messages from client, but keep connection open
            await websocket.receive_text()
    except WebSocketDisconnect:
        active_websockets.discard(websocket)
        logger.info(f"Dashboard client disconnected. Total clients: {len(active_websockets)}")
    except Exception as e:
        logger.error(f"WebSocket connection error: {e}")
        active_websockets.discard(websocket)

# HTML routing
static_dir = os.path.join(os.path.dirname(__file__), "static")
if os.path.exists(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

@app.get("/")
def read_root():
    index_path = os.path.join(static_dir, "index.html")
    if os.path.exists(index_path):
        with open(index_path, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    return {"message": "Welcome to Panopticon. Web UI files are missing or incomplete."}

@app.get("/visualizer")
def read_visualizer():
    """Serves the Spatial Architecture Visualizer page."""
    viz_path = os.path.join(static_dir, "visualizer.html")
    if os.path.exists(viz_path):
        with open(viz_path, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    return {"message": "Visualizer page not found."}
