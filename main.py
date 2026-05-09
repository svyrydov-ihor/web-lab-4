import asyncio
import uvicorn
import httpx
import jwt

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, HTTPException, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import RedirectResponse, HTMLResponse, FileResponse
from jwt import PyJWKClient

import schema_pb2
from binance_streamer import BinanceStreamer
from connection_manager import ConnectionManager


CLIENT_ID = "web_lab_4_id"
CLIENT_SECRET = "web_lab_4_secret"
CASDOOR_URL = "http://localhost:8000"
REDIRECT_URI = "https://localhost/callback"
CASDOOR_ORG = "web_lab_users"
CASDOOR_APP = "casdoor_app_name"

jwks_client = PyJWKClient(f"{CASDOOR_URL}/.well-known/jwks")

connection_manager = ConnectionManager()
binance_streamer = BinanceStreamer(connection_manager)


@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Starting Binance worker...")
    worker_task = asyncio.create_task(binance_streamer.start())

    yield

    print("Server stop, stopping Binance worker")
    worker_task.cancel()
    try:
        await worker_task
    except asyncio.CancelledError:
        print("Binance worker stopped successfully")

app = FastAPI(lifespan=lifespan)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    token = websocket.cookies.get("auth_token")
    if not token:
        await websocket.close(code=1008)
        return

    try:
        signing_key = jwks_client.get_signing_key_from_jwt(token)
        jwt.decode(token, signing_key.key, algorithms=["RS256"], audience=CLIENT_ID)
    except Exception:
        await websocket.close(code=1008)
        return

    await connection_manager.connect(websocket)

    try:
        while True:
            data = await websocket.receive_bytes()

            client_msg = schema_pb2.ClientSubscription()
            client_msg.ParseFromString(data)

            symbols = list(client_msg.symbols)
            connection_manager.subscribe(websocket, symbols)
            print(f"Client subscribed to: {symbols}")

    except WebSocketDisconnect:
        connection_manager.disconnect(websocket)

@app.get("/schema.proto")
async def get_schema():
    return FileResponse("schema.proto")

@app.get("/login")
async def login():
    auth_url = (
        f"{CASDOOR_URL}/login/oauth/authorize?"
        f"client_id={CLIENT_ID}&response_type=code&redirect_uri={REDIRECT_URI}&"
        f"scope=openid profile email&state=random_state_string"
    )
    return RedirectResponse(auth_url)

@app.get("/callback")
async def callback(code: str, response: Response):
    token_url = f"{CASDOOR_URL}/api/login/oauth/access_token"
    data = {
        "grant_type": "authorization_code",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "code": code,
        "redirect_uri": REDIRECT_URI
    }

    async with httpx.AsyncClient() as client:
        res = await client.post(token_url, data=data)
        if res.status_code != 200:
            raise HTTPException(status_code=400, detail="Failed to fetch token")

        token_data = res.json()
        access_token = token_data.get("access_token")

        response = RedirectResponse(url="/")
        response.set_cookie(key="auth_token", value=access_token, httponly=True, secure=True)
        return response

@app.get("/user-info")
async def user_info(request: Request):
    token = request.cookies.get("auth_token")
    if not token:
        raise HTTPException(status_code=401, detail="Unauthorized")

    try:
        signing_key = jwks_client.get_signing_key_from_jwt(token)

        payload = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            audience=CLIENT_ID,
            options={"verify_signature": False}
        )

        filtered_user = {
            "owner": payload.get("owner"),
            "name": payload.get("name"),
            "displayName": payload.get("displayName"),
            "firstName": payload.get("firstName"),
            "lastName": payload.get("lastName")
        }

        return {"user": filtered_user, "status": "Token is valid"}
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token")

@app.get("/", response_class=HTMLResponse)
async def serve_frontend():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)