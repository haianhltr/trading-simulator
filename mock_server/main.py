from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Dict, Any
import asyncio
import json

from generator import PriceGenerator
from scenarios import ScenarioExecutor
from config import GeneratorMode

app = FastAPI(title="Mock Market Server")

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize generator
generator = PriceGenerator()
scenario_executor = ScenarioExecutor(generator)

# Background task for continuous generation
generation_task = None

class ModeChangeRequest(BaseModel):
    mode: str
    params: Optional[Dict[str, Any]] = None

class InjectRequest(BaseModel):
    price: float
    volume: float

@app.on_event("startup")
async def startup_event():
    """Start tick generation on startup"""
    global generation_task
    generation_task = asyncio.create_task(generator.start_generation())

@app.on_event("shutdown")
async def shutdown_event():
    """Clean up on shutdown"""
    global generation_task
    if generation_task:
        generation_task.cancel()

@app.get("/health")
async def health():
    """Health check endpoint"""
    stats = generator.get_stats()
    return {
        "status": "healthy",
        "uptime_seconds": stats["uptime_seconds"]
    }

@app.get("/trades")
async def get_trades(limit: int = 100):
    """Get recent trades"""
    return generator.get_recent_ticks(limit)

@app.get("/stream")
async def stream_trades(request: Request):
    """Server-Sent Events stream of trades"""
    async def event_generator():
        try:
            while True:
                # Check if client disconnected
                if await request.is_disconnected():
                    break

                # Wait for new tick
                await asyncio.sleep(1 / generator.tick_rate)

                if generator.tick_buffer:
                    tick = generator.tick_buffer[-1]
                    yield f"data: {json.dumps(tick)}\n\n"

        except asyncio.CancelledError:
            pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        }
    )

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time trades"""
    await websocket.accept()
    generator.ws_subscribers.add(websocket)

    try:
        # Keep connection alive and wait for messages
        while True:
            # We don't expect messages from client, just keep alive
            await asyncio.sleep(1)

    except Exception:
        pass
    finally:
        generator.ws_subscribers.discard(websocket)

@app.post("/control/mode")
async def change_mode(request: ModeChangeRequest):
    """Change generator mode"""
    try:
        mode = GeneratorMode(request.mode)
        generator.mode = mode

        if mode == GeneratorMode.SCRIPTED and request.params:
            scenario = request.params.get("scenario")
            if scenario:
                asyncio.create_task(
                    scenario_executor.execute_scenario(scenario, request.params)
                )

        return {"success": True, "mode": mode.value}
    except ValueError as e:
        return {"success": False, "error": str(e)}

@app.post("/control/inject")
async def inject_tick(request: InjectRequest):
    """Inject a single tick"""
    tick = generator.inject_tick(request.price, request.volume)

    # Send to subscribers
    for ws in list(generator.ws_subscribers):
        try:
            await ws.send_json(tick)
        except Exception:
            generator.ws_subscribers.discard(ws)

    return {"success": True, "event_id": tick["event_id"]}

@app.post("/control/pause")
async def pause_generation():
    """Pause tick generation"""
    generator.paused = True
    return {"success": True, "paused": True}

@app.post("/control/resume")
async def resume_generation():
    """Resume tick generation"""
    generator.paused = False
    return {"success": True, "paused": False}

@app.get("/control/stats")
async def get_stats():
    """Get generator statistics"""
    return generator.get_stats()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)