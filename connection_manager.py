from typing import Dict, Set, List
from fastapi import WebSocket


class ConnectionManager:
    def __init__(self):
        self.subscriptions: Dict[str, Set[WebSocket]] = {}

    async def connect(self, websocket: WebSocket):
        await websocket.accept()

    def disconnect(self, websocket: WebSocket):
        for symbol in self.subscriptions:
            if websocket in self.subscriptions[symbol]:
                self.subscriptions[symbol].remove(websocket)

    def subscribe(self, websocket: WebSocket, symbols: List[str]):
        self.disconnect(websocket)
        for symbol in symbols:
            if symbol not in self.subscriptions:
                self.subscriptions[symbol] = set()
            self.subscriptions[symbol].add(websocket)

    async def broadcast(self, symbol: str, message_bytes: bytes):
        if symbol in self.subscriptions:
            for connection in self.subscriptions[symbol]:
                try:
                    await connection.send_bytes(message_bytes)
                except Exception:
                    pass