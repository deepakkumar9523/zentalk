# zentalk/main.py
import os
import asyncio
import jwt
import logging
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, status
from dotenv import load_dotenv
from sonic_client import NovaSonicClient

# Load environment variables from .env file
load_dotenv()

app = FastAPI()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- Configuration ---
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
SUPABASE_JWT_SECRET = os.getenv("SUPABASE_JWT_SECRET")

if not SUPABASE_JWT_SECRET:
    raise ValueError("SUPABASE_JWT_SECRET environment variable not set.")

async def forward_to_client(websocket: WebSocket, sonic_client: NovaSonicClient):
    """Listens for messages from Bedrock and forwards them to the client."""
    try:
        while sonic_client.is_connected():
            event = await sonic_client.receive_event()
            await websocket.send_json(event)
    except Exception as e:
        logger.error(f"Error forwarding to client: {e}")

async def forward_to_bedrock(websocket: WebSocket, sonic_client: NovaSonicClient):
    """Listens for messages from the client and forwards them to Bedrock."""
    try:
        while sonic_client.is_connected():
            data = await websocket.receive_json()
            await sonic_client.send_event(data)
    except Exception as e:
        logger.error(f"Error forwarding to Bedrock: {e}")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: str = Query(...)):
    """Handles WebSocket connections, authentication, and bidirectional streaming."""
    
    # 1. Authenticate the connection using the Supabase JWT
    try:
        jwt.decode(token, SUPABASE_JWT_SECRET, algorithms=["HS256"])
        await websocket.accept()
        logger.info(f"Client authenticated and WebSocket connection accepted.")
    except jwt.PyJWTError as e:
        logger.error(f"JWT Authentication failed: {e}")
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    # 2. Initialize and connect the Nova Sonic Client
    sonic_client = NovaSonicClient(region=AWS_REGION)
    is_connected = await sonic_client.connect()
    
    if not is_connected:
        logger.error("Failed to connect to AWS Bedrock.")
        await websocket.close(code=status.WS_1011_INTERNAL_ERROR)
        return

    # 3. Start concurrent tasks for bidirectional streaming
    try:
        # Task to manage the connection with Bedrock
        bedrock_task = asyncio.create_task(sonic_client.run_stream())
        
        # Task to forward messages from Bedrock to the client
        client_sender_task = asyncio.create_task(forward_to_client(websocket, sonic_client))
        
        # Task to forward messages from the client to Bedrock
        bedrock_sender_task = asyncio.create_task(forward_to_bedrock(websocket, sonic_client))

        done, pending = await asyncio.wait(
            [bedrock_task, client_sender_task, bedrock_sender_task],
            return_when=asyncio.FIRST_COMPLETED,
        )

        # Clean up pending tasks on completion or disconnect
        for task in pending:
            task.cancel()

    except WebSocketDisconnect:
        logger.info("Client disconnected.")
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
    finally:
        await sonic_client.close()
        logger.info("Cleaned up resources for the connection.")

@app.get("/")
async def root():
    return {"message": "Zentalk WebSocket server is running."}

# To run this server locally: uvicorn main:app --host 0.0.0.0 --port 8000