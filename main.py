from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from typing import List
from pydantic import BaseModel
from datetime import datetime
import asyncio
from contextlib import asynccontextmanager


class ConnectionManager:
    def __init__(self):
        # Store tuple: (websocket, severity)
        self.active_connections: List[tuple[WebSocket, str | None]] = []

    async def connect(self, websocket: WebSocket, severity: str | None = None):
        await websocket.accept()
        self.active_connections.append((websocket, severity))
        print(f"Active connections: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        self.active_connections = [
            (ws, sev) for ws, sev in self.active_connections if ws != websocket
        ]
        print(f"Active connections: {len(self.active_connections)}")

    async def broadcast(self, message: dict):
        for connection, sev_filter in self.active_connections:
            # Skip if severity filter exists and doesn't match
            if sev_filter and message.get("severity") != sev_filter:
                continue
            try:
                await connection.send_json(message)
            except Exception:
                self.disconnect(connection)

    async def heartbeat(self):
        """Send ping to all clients every 10 seconds"""
        while True:
            for connection, _ in self.active_connections:
                try:
                    await connection.send_json({"type": "ping"})
                except Exception:
                    self.disconnect(connection)
            await asyncio.sleep(10)

manager = ConnectionManager()

class SecurityEventIn(BaseModel):
    event_type : str
    ip : str
    severity : str
    message : str

class SecurityEventOut(SecurityEventIn):
    timestamp : str



def create_security_event(event: SecurityEventIn) -> SecurityEventOut:
    return SecurityEventOut(
        timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        event_type = event.event_type,
        ip = event.ip,
        severity=event.severity,
        message = event.message
    )

@asynccontextmanager
async def lifespan(app: FastAPI):
    # STARTUP: create heartbeat task
    asyncio.create_task(manager.heartbeat())
    yield
    # SHUTDOWN: optional cleanup
    print("Shutting down server...")



app = FastAPI(lifespan=lifespan)

@app.get("/health")
def health():
    return "status: ok"

@app.post("/generate_event", response_model=SecurityEventOut)
async def generate_event(event:SecurityEventIn):
    final_event = create_security_event(event)

    await manager.broadcast(final_event.model_dump())
    return final_event




@app.websocket("/ws/alerts")
async def websocket_alert(websocket: WebSocket, severity: str = Query(None)):
    await manager.connect(websocket, severity)

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)