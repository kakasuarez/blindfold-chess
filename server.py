import asyncio
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
import json
import bisect
from contextlib import suppress
from opponent import Opponent
import time

pool = []

lock = asyncio.Lock()


async def find_opponent(rating):
    # create a lock to avoid multiple matches with same opponent
    async with lock:
        if not pool:
            return None
        lower = Opponent(None, rating - 200, float("-inf"))
        higher = Opponent(None, rating + 200, float("inf"))
        lo = bisect.bisect_left(pool, lower)
        hi = bisect.bisect_right(pool, higher)
        if lo == hi:
            return None
        candidates = pool[lo:hi]
        opponent = min(candidates, key=lambda x: x.timestamp)
        pool.remove(opponent)
        return opponent


async def add_to_pool(websocket, event):
    opponent = Opponent(websocket, event["rating"], timestamp=time.time())
    async with lock:
        bisect.insort(pool, opponent)
    return opponent


async def remove_player(player):
    async with lock:
        if player in pool:
            pool.remove(player)


async def relay_messages(sender, receiver):
    async for message in sender:
        await receiver.send(message)


async def start_game(player1, player2):
    await player1.send(json.dumps({"type": "matched"}))
    await player2.send(json.dumps({"type": "matched"}))

    relay_1_to_2 = asyncio.create_task(relay_messages(player1, player2))
    relay_2_to_1 = asyncio.create_task(relay_messages(player2, player1))

    done, pending = await asyncio.wait(
        {relay_1_to_2, relay_2_to_1},
        return_when=asyncio.FIRST_COMPLETED,
    )

    for task in pending:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    for task in done:
        with suppress(ConnectionClosed):
            task.result()

    with suppress(Exception):
        await player1.close()
    with suppress(Exception):
        await player2.close()


async def handler(websocket):
    queued_player = None
    try:
        message = await websocket.recv()
        print(message)
        event = json.loads(message)
        assert event["type"] == "join"

        opponent = await find_opponent(event["rating"])
        if opponent is None:
            queued_player = await add_to_pool(websocket, event)
            await websocket.send(json.dumps({"type": "queued"}))
            await websocket.wait_closed()
            return

        await start_game(websocket, opponent.websocket)
    except ConnectionClosed:
        pass
    finally:
        if queued_player is not None:
            await remove_player(queued_player)
        try:
            await websocket.close()
        except Exception:
            pass


async def main():
    async with serve(handler, "", 8001) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
