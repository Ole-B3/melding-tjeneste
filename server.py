"""Stinkytoe chat server.

Serves index.html / room.html / indexstyle.css and relays chat messages
between everyone in the same room over WebSockets.

Run:  pip install aiohttp
      python server.py
"""
import json
import os
import pathlib
import socket
import time

from aiohttp import web, WSMsgType

BASE = pathlib.Path(__file__).resolve().parent
PORT = int(os.environ.get("PORT", 8080))

HISTORY_LIMIT = 50   # messages replayed to someone who joins
MAX_TEXT = 500       # characters per message
MAX_NAME = 20
MAX_CODE = 32

# code -> {"clients": {ws: name}, "history": [chat entries]}
rooms = {}


async def send_safe(ws, data):
    try:
        await ws.send_str(data)
    except Exception:
        pass  # the connection is closing; its handler cleans up


async def broadcast(room, payload):
    data = json.dumps(payload)
    for ws in list(room["clients"]):
        await send_safe(ws, data)


async def broadcast_users(room):
    await broadcast(room, {"type": "users", "users": list(room["clients"].values())})


async def ws_handler(request):
    ws = web.WebSocketResponse(heartbeat=25, max_msg_size=8192)
    await ws.prepare(request)

    room = None
    code = None
    name = None

    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            try:
                data = json.loads(msg.data)
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue

            kind = data.get("type")

            if kind == "join" and room is None:
                code = str(data.get("code", "")).strip().lower()[:MAX_CODE]
                name = str(data.get("name", "")).strip()[:MAX_NAME] or "Anonymous"
                if not code:
                    await ws.close()
                    break
                room = rooms.setdefault(code, {"clients": {}, "history": []})
                room["clients"][ws] = name
                await send_safe(ws, json.dumps({"type": "history", "messages": room["history"]}))
                await broadcast(room, {"type": "system", "text": f"{name} joined"})
                await broadcast_users(room)

            elif kind == "chat" and room is not None:
                text = str(data.get("text", "")).strip()[:MAX_TEXT]
                if not text:
                    continue
                entry = {
                    "type": "chat",
                    "name": name,
                    "text": text,
                    "time": int(time.time() * 1000),
                }
                room["history"].append(entry)
                del room["history"][:-HISTORY_LIMIT]
                await broadcast(room, entry)
    finally:
        if room is not None:
            room["clients"].pop(ws, None)
            if room["clients"]:
                await broadcast(room, {"type": "system", "text": f"{name} left"})
                await broadcast_users(room)
            elif rooms.get(code) is room:
                del rooms[code]  # empty room: forget it and its history

    return ws


def static_file(filename):
    async def handler(request):
        return web.FileResponse(BASE / filename)
    return handler


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))  # no packets are actually sent
        return s.getsockname()[0]
    except Exception:
        return None
    finally:
        s.close()


def make_app():
    app = web.Application()
    # Only these files are public, so server.py itself is never served.
    app.add_routes([
        web.get("/", static_file("index.html")),
        web.get("/index.html", static_file("index.html")),
        web.get("/room.html", static_file("room.html")),
        web.get("/indexstyle.css", static_file("indexstyle.css")),
        web.get("/ws", ws_handler),
    ])
    return app


if __name__ == "__main__":
    print(f"On this computer:  http://localhost:{PORT}")
    ip = lan_ip()
    if ip:
        print(f"On your network:   http://{ip}:{PORT}")
    web.run_app(make_app(), host="0.0.0.0", port=PORT, print=None)
