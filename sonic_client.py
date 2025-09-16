# zentalk/sonic_client.py
import asyncio
import base64
import json
import boto3
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class NovaSonicClient:
    """
    Manages a single bidirectional streaming session with AWS Bedrock Nova Sonic.
    """
    def __init__(self, region: str, model_id: str = 'amazon.nova-sonic-v1:0'):
        self.region = region
        self.model_id = model_id
        self.bedrock_runtime = boto3.client("bedrock-runtime", region_name=self.region)
        self.stream = None
        # Queues for managing async communication between WebSocket and Bedrock
        self.bedrock_input_queue = asyncio.Queue()
        self.bedrock_output_queue = asyncio.Queue()

    async def connect(self):
        """Establishes the bidirectional stream with Bedrock."""
        try:
            self.stream = await self.bedrock_runtime.invoke_model_with_bidirectional_stream(
                modelId=self.model_id
            )
            logger.info("Successfully connected to Bedrock Nova Sonic.")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Bedrock: {e}")
            return False

    async def _send_to_bedrock(self):
        """Task to pull events from the input queue and send them to Bedrock."""
        input_stream = self.stream.get("inputStream")
        while True:
            try:
                event_bytes = await self.bedrock_input_queue.get()
                await input_stream.send(event_bytes)
                self.bedrock_input_queue.task_done()
            except Exception as e:
                logger.error(f"Error sending data to Bedrock: {e}")
                break
    
    async def _receive_from_bedrock(self):
        """Task to receive events from Bedrock and put them into the output queue."""
        output_stream = self.stream.get("outputStream")
        async for event in output_stream:
            if "chunk" in event:
                chunk = event["chunk"]
                await self.bedrock_output_queue.put(chunk["bytes"])

    async def run_stream(self):
        """Runs the sender and receiver tasks concurrently."""
        if not self.stream:
            raise ConnectionError("Bedrock connection not established.")

        sender_task = asyncio.create_task(self._send_to_bedrock())
        receiver_task = asyncio.create_task(self._receive_from_bedrock())
        
        await asyncio.gather(sender_task, receiver_task)

    async def send_event(self, event_data: dict):
        """Encodes and queues an event to be sent to Bedrock."""
        event_json = json.dumps(event_data)
        await self.bedrock_input_queue.put(event_json.encode('utf-8'))

    async def receive_event(self):
        """Dequeues and decodes an event received from Bedrock."""
        event_bytes = await self.bedrock_output_queue.get()
        event_json = event_bytes.decode('utf-8')
        return json.loads(event_json)

    def is_connected(self) -> bool:
        return self.stream is not None

    async def close(self):
        """Closes the Bedrock stream."""
        if self.stream:
            input_stream = self.stream.get("inputStream")
            await input_stream.close()
            self.stream = None
            logger.info("Bedrock connection closed.")