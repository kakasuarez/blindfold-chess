import asyncio
from websockets.asyncio.client import connect
import json
from websockets.exceptions import ConnectionClosed


async def send_messages(websocket):
    while True:
        text = await asyncio.to_thread(input, "You: ")
        text = text.strip()
        if not text:
            continue
        if text.lower() in {"quit", "exit"}:
            await websocket.close()
            return
        event = {"type": "chat", "text": text}
        await websocket.send(json.dumps(event))


async def receive_messages(websocket):
    chat_task = None
    try:
        async for raw_message in websocket:
            try:
                event = json.loads(raw_message)
            except json.JSONDecodeError:
                print(f"Opponent: {raw_message}")
                continue

            event_type = event.get("type")

            if event_type == "queued":
                print("Queued... waiting for an opponent")
            elif event_type == "matched":
                print("Matched! Start chatting (type 'quit' to leave).")
                if chat_task is None or chat_task.done():
                    chat_task = asyncio.create_task(send_messages(websocket))
            elif event_type == "chat":
                print(f"Opponent: {event.get('text', '')}")
            else:
                print(f"Received event: {event}")
    except ConnectionClosed:
        pass
    finally:
        if chat_task is not None and not chat_task.done():
            chat_task.cancel()


async def main():
    uri = "ws://localhost:8001"
    async with connect(uri=uri) as websocket:
        rating = int(input("Enter rating:\n"))
        event = {"type": "join", "rating": rating}
        await websocket.send(json.dumps(event))
        await receive_messages(websocket)


if __name__ == "__main__":
    asyncio.run(main())
