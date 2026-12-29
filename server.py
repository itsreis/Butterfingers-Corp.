#!/usr/bin/env python3
"""
Butterfingers Co. — Zero-Dependency WebSocket Room-Code Relay Server.
Implements RFC 6455 WebSocket + plain HTTP GET /health (200 OK) using only Python 3 stdlib.
Allows players to host and join co-op rooms via 4-char codes without local IP or port forwarding.

Usage:
  python3 server.py --host 0.0.0.0 --port 8765
"""

import argparse
import asyncio
import base64
import hashlib
import json
import os
import random
import struct
from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # omits O, 0, I, 1


@dataclass
class Peer:
    peer_id: int
    name: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    room_code: str = ""
    closed: bool = False


@dataclass
class Room:
    code: str
    host_id: int
    sector: str = "mansion"
    next_peer_id: int = 2
    peers: Dict[int, Peer] = field(default_factory=dict)


rooms: Dict[str, Room] = {}


def generate_room_code() -> str:
    for _ in range(1000):
        code = "".join(random.choice(CODE_ALPHABET) for _ in range(4))
        if code not in rooms:
            return code
    raise RuntimeError("No free room codes available")


def encode_ws_frame(payload: bytes, opcode: int = 0x1) -> bytes:
    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))  # FIN=1
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))
    return bytes(header) + payload


async def send_ws_text(writer: asyncio.StreamWriter, obj: dict) -> None:
    if writer.is_closing():
        return
    data = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    writer.write(encode_ws_frame(data, opcode=0x1))
    await writer.drain()


async def send_ws_binary(writer: asyncio.StreamWriter, data: bytes) -> None:
    if writer.is_closing():
        return
    writer.write(encode_ws_frame(data, opcode=0x2))
    await writer.drain()


async def read_ws_frame(reader: asyncio.StreamReader) -> Optional[Tuple[int, bytes]]:
    try:
        hdr = await reader.readexactly(2)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    b0, b1 = hdr[0], hdr[1]
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    if length == 126:
        ext = await reader.readexactly(2)
        length = struct.unpack("!H", ext)[0]
    elif length == 127:
        ext = await reader.readexactly(8)
        length = struct.unpack("!Q", ext)[0]
    if length > 4 * 1024 * 1024:
        return None
    mask_key = await reader.readexactly(4) if masked else b""
    payload = bytearray(await reader.readexactly(length)) if length > 0 else bytearray()
    if masked:
        for i in range(length):
            payload[i] ^= mask_key[i & 3]
    return opcode, bytes(payload)


async def cleanup_peer(peer: Optional[Peer]) -> None:
    if peer is None or peer.closed:
        return
    peer.closed = True
    code = peer.room_code
    if not code or code not in rooms:
        return
    room = rooms[code]
    room.peers.pop(peer.peer_id, None)
    if peer.peer_id == room.host_id:
        # Host left -> notify everyone and close room
        remaining = list(room.peers.values())
        rooms.pop(code, None)
        for other in remaining:
            try:
                await send_ws_text(other.writer, {"type": "room_closed", "reason": "host_disconnected"})
                other.writer.close()
            except Exception:
                pass
        print(f"[Relay] Room {code} closed (host disconnected)")
    else:
        for other in list(room.peers.values()):
            try:
                await send_ws_text(other.writer, {"type": "peer_left", "peer_id": peer.peer_id})
            except Exception:
                pass
        print(f"[Relay] Peer {peer.peer_id} left room {code}")


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    peer: Optional[Peer] = None
    try:
        raw_req = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
    except Exception:
        writer.close()
        return

    lines = raw_req.decode("utf-8", errors="replace").split("\r\n")
    if not lines:
        writer.close()
        return

    req_parts = lines[0].split(" ")
    method = req_parts[0] if len(req_parts) >= 1 else ""
    path = req_parts[1] if len(req_parts) >= 2 else "/"

    headers: Dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    # Plain HTTP healthcheck for Fly.io / Render / Railway
    if headers.get("upgrade", "").lower() != "websocket":
        if method == "GET" and (path == "/health" or path == "/"):
            body = json.dumps({"status": "ok", "rooms": len(rooms)}).encode("utf-8")
            resp = (
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("utf-8") + body
            writer.write(resp)
            await writer.drain()
        else:
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
        writer.close()
        return

    ws_key = headers.get("sec-websocket-key", "")
    if not ws_key:
        writer.close()
        return
    accept = base64.b64encode(hashlib.sha1((ws_key + WS_GUID).encode("utf-8")).digest()).decode("utf-8")
    handshake = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    ).encode("utf-8")
    writer.write(handshake)
    await writer.drain()

    try:
        while True:
            frame = await read_ws_frame(reader)
            if frame is None:
                break
            opcode, payload = frame
            if opcode == 0x8:  # Close
                writer.write(encode_ws_frame(b"", opcode=0x8))
                await writer.drain()
                break
            elif opcode == 0x9:  # Ping -> Pong
                writer.write(encode_ws_frame(payload, opcode=0xA))
                await writer.drain()
                continue
            elif opcode == 0xA:  # Pong
                continue
            elif opcode == 0x2:  # Binary relay frame: [u32 target][u32 sender][payload]
                if peer is None or peer.room_code not in rooms or len(payload) < 8:
                    continue
                room = rooms[peer.room_code]
                target_id = struct.unpack("<I", payload[0:4])[0]
                forwarded = struct.pack("<II", target_id, peer.peer_id) + payload[8:]
                if target_id == 0:
                    for pid, other in list(room.peers.items()):
                        if pid != peer.peer_id:
                            await send_ws_binary(other.writer, forwarded)
                elif target_id in room.peers:
                    await send_ws_binary(room.peers[target_id].writer, forwarded)
                continue
            elif opcode == 0x1:  # Text JSON frame
                try:
                    msg = json.loads(payload.decode("utf-8"))
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                mtype = msg.get("type", "")
                if mtype == "create_room":
                    code = generate_room_code()
                    pname = str(msg.get("name", "Anfitrião"))[:24] or "Anfitrião"
                    sector = str(msg.get("sector", "mansion"))
                    peer = Peer(peer_id=1, name=pname, reader=reader, writer=writer, room_code=code)
                    room = Room(code=code, host_id=1, sector=sector, next_peer_id=2, peers={1: peer})
                    rooms[code] = room
                    await send_ws_text(writer, {
                        "type": "room_created",
                        "code": code,
                        "peer_id": 1,
                        "name": pname,
                    })
                    print(f"[Relay] Room {code} created by {pname} ({sector})")
                elif mtype == "join_room":
                    code = str(msg.get("code", "")).strip().upper()
                    pname = str(msg.get("name", "Agente"))[:24] or "Agente"
                    if code not in rooms:
                        await send_ws_text(writer, {
                            "type": "error",
                            "message": f"Sala '{code}' não encontrada.",
                        })
                        continue
                    room = rooms[code]
                    if len(room.peers) >= 4:
                        await send_ws_text(writer, {
                            "type": "error",
                            "message": f"Sala '{code}' está cheia (máx. 4 agentes).",
                        })
                        continue
                    pid = room.next_peer_id
                    room.next_peer_id += 1
                    peer = Peer(peer_id=pid, name=pname, reader=reader, writer=writer, room_code=code)
                    room.peers[pid] = peer
                    peer_list = [{"peer_id": p.peer_id, "name": p.name} for p in room.peers.values()]
                    await send_ws_text(writer, {
                        "type": "room_joined",
                        "code": code,
                        "peer_id": pid,
                        "host_id": room.host_id,
                        "sector": room.sector,
                        "peers": peer_list,
                    })
                    for other_id, other in list(room.peers.items()):
                        if other_id != pid:
                            await send_ws_text(other.writer, {
                                "type": "peer_joined",
                                "peer_id": pid,
                                "name": pname,
                            })
                    print(f"[Relay] Peer {pid} ({pname}) joined room {code}")
                elif mtype == "relay":
                    if peer is None or peer.room_code not in rooms:
                        continue
                    room = rooms[peer.room_code]
                    target_id = int(msg.get("to", 0))
                    out = {
                        "type": "relay",
                        "from": peer.peer_id,
                        "channel": str(msg.get("channel", "event")),
                        "payload": msg.get("payload"),
                    }
                    if target_id == 0:
                        for other_id, other in list(room.peers.items()):
                            if other_id != peer.peer_id:
                                await send_ws_text(other.writer, out)
                    elif target_id in room.peers:
                        await send_ws_text(room.peers[target_id].writer, out)
    except Exception as exc:
        print(f"[Relay] Client error: {exc}")
    finally:
        await cleanup_peer(peer)
        try:
            writer.close()
        except Exception:
            pass


async def run_server(host: str, port: int) -> None:
    server = await asyncio.start_server(handle_client, host, port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets)
    print(f"[Relay] Butterfingers Relay Server listening on {addrs}", flush=True)
    async with server:
        await server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(description="Butterfingers Co. WebSocket Room-Code Relay Server")
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8765")))
    args = parser.parse_args()
    asyncio.run(run_server(args.host, args.port))


if __name__ == "__main__":
    main()
