import asyncio
import json
import websockets
import schema_pb2


class BinanceStreamer:
    def __init__(self, connection_manager, streams: list = None):
        self.connection_manager = connection_manager

        if streams is None:
            streams = ["btcusdt", "ethusdt", "solusdt", "xrpusdt"]

        stream_string = "/".join([f"{s}@ticker" for s in streams])
        self.uri = f"wss://stream.binance.com:9443/stream?streams={stream_string}"

    async def start(self):
        while True:
            try:
                async with websockets.connect(self.uri) as ws:
                    print(f"Successfully connected to Binance WS: {self.uri}")
                    while True:
                        data = await ws.recv()
                        await self._process_message(data)

            except Exception as e:
                print(f"Error with connecting to Binance: {e}. Retrying after 5 secods...")
                await asyncio.sleep(5)

    async def _process_message(self, data: str):
        json_data = json.loads(data)

        stream_data = json_data.get("data", {})
        symbol = stream_data.get("s")
        price = stream_data.get("c")

        if symbol and price:
            pb_update = schema_pb2.TickerUpdate()
            pb_update.symbol = symbol
            pb_update.price = price

            await self.connection_manager.broadcast(symbol, pb_update.SerializeToString())