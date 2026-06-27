#!/usr/bin/env python3
"""
Internet Sharer - Relay Server
Central WebSocket hub that bridges internet sharers (donors) and users (consumers).
Deploy this on a public server (Render, Railway, VPS, etc.)
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
import uuid

try:
    import websockets
except ImportError:
    print("Missing websockets library. Run: pip install websockets")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("relay")

# ── In-memory state ─────────────────────────────────────────────
donors: dict[str, "websockets.ServerConnection"] = {}         # donor_id -> ws
donor_meta: dict[str, dict] = {}                              # donor_id -> metadata
sessions: dict[str, dict] = {}                                # session_id -> state

CONNECT_TIMEOUT = 15  # seconds


def send(ws, data: dict):
    """Send JSON safely."""
    return ws.send(json.dumps(data))


async def cleanup_session(session_id: str, reason: str = "closed"):
    """Close and remove a session."""
    session = sessions.pop(session_id, None)
    if not session:
        return
    logger.info(f"Session {session_id} closed: {reason}")
    for key in ("consumer_ws", "donor_ws"):
        ws = session.get(key)
        if ws and not ws.close_code:
            try:
                await send(ws, {"type": "close", "session_id": session_id, "reason": reason})
            except Exception:
                pass


# ── Donor handler ──────────────────────────────────────────────
async def handle_donor(websocket, first_msg: dict):
    """Handle a donor (internet sharer) connection."""
    donor_id = str(uuid.uuid4())[:8]
    donors[donor_id] = websocket
    donor_meta[donor_id] = {"id": donor_id, "name": f"Donor-{donor_id}"}

    # Process register from first_msg
    meta = first_msg.get("metadata", {})
    donor_meta[donor_id].update(meta)
    logger.info(f"✅ Donor registered: {donor_id}  meta={meta}")
    await send(websocket, {"type": "registered", "donor_id": donor_id})

    try:
        async for raw in websocket:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            t = msg.get("type")

            if t == "ping":
                await send(websocket, {"type": "pong", "donor_id": donor_id})

            elif t == "data":
                session_id = msg["session_id"]
                payload = msg["data"]
                session = sessions.get(session_id)
                if session:
                    cws = session.get("consumer_ws")
                    if cws and not cws.close_code:
                        try:
                            await send(cws, {"type": "data", "session_id": session_id, "data": payload})
                        except Exception:
                            await cleanup_session(session_id, "consumer disconnected")

            elif t == "connect_ack":
                session_id = msg["session_id"]
                session = sessions.get(session_id)
                if session:
                    session["connected"] = True
                    cws = session.get("consumer_ws")
                    if cws and not cws.close_code:
                        await send(cws, {"type": "connect_ack", "session_id": session_id})
                    if session.get("timeout_task"):
                        session["timeout_task"].cancel()

            elif t == "close":
                await cleanup_session(msg["session_id"], "donor closed")

            else:
                logger.debug(f"Donor {donor_id} unknown msg: {t}")

    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        logger.error(f"Donor {donor_id} error: {e}")
    finally:
        donors.pop(donor_id, None)
        donor_meta.pop(donor_id, None)
        stale = [sid for sid, s in list(sessions.items()) if s.get("donor_id") == donor_id]
        for sid in stale:
            await cleanup_session(sid, "donor gone")
        logger.info(f"Donor cleaned up: {donor_id}")


# ── Consumer handler ───────────────────────────────────────────
async def handle_consumer(websocket, first_msg: dict = None):
    """Handle a consumer (internet user) connection."""

    async def connect_timeout(sid: str):
        await asyncio.sleep(CONNECT_TIMEOUT)
        sess = sessions.get(sid)
        if sess and not sess.get("connected"):
            await cleanup_session(sid, "connect timeout")
            cws = sess.get("consumer_ws")
            if cws and not cws.close_code:
                try:
                    await send(cws, {
                        "type": "error",
                        "session_id": sid,
                        "message": f"Donor {sess.get('donor_id')} failed to connect to {sess.get('host')}:{sess.get('port')}",
                    })
                except Exception:
                    pass

    await handle_consumer_msg(websocket, first_msg, connect_timeout)

    try:
        async for raw in websocket:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            await handle_consumer_msg(websocket, msg, connect_timeout)
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        logger.error(f"Consumer error: {e}")
    finally:
        stale = [sid for sid, s in list(sessions.items()) if s.get("consumer_ws") is websocket]
        for sid in stale:
            await cleanup_session(sid, "consumer gone")


async def handle_consumer_msg(websocket, msg: dict, timeout_factory):
    """Process one consumer message."""
    if msg is None:
        return

    t = msg.get("type")

    if t == "list_donors":
        available = [
            {"id": did, **donor_meta.get(did, {})}
            for did, ws in donors.items()
            if ws and not ws.close_code
        ]
        await send(websocket, {"type": "donors", "donors": available})

    elif t == "connect":
        donor_id = msg["donor_id"]
        host = msg["host"]
        port = msg["port"]
        session_id = str(uuid.uuid4())

        donor_ws = donors.get(donor_id)
        if not donor_ws or donor_ws.close_code:
            await send(websocket, {
                "type": "error", "session_id": session_id,
                "message": f"Donor {donor_id} not available",
            })
            return

        try:
            await send(donor_ws, {
                "type": "connect", "session_id": session_id,
                "host": host, "port": port,
            })
        except Exception as e:
            await send(websocket, {
                "type": "error", "session_id": session_id,
                "message": f"Failed to reach donor: {e}",
            })
            return

        session = {
            "consumer_ws": websocket,
            "donor_ws": donor_ws,
            "donor_id": donor_id,
            "host": host,
            "port": port,
            "connected": False,
        }
        session["timeout_task"] = asyncio.create_task(timeout_factory(session_id))
        sessions[session_id] = session

        await send(websocket, {
            "type": "session_ready", "session_id": session_id, "donor_id": donor_id,
        })

    elif t == "data":
        session_id = msg["session_id"]
        payload = msg["data"]
        session = sessions.get(session_id)
        if not session:
            await send(websocket, {"type": "error", "session_id": session_id, "message": "Session not found"})
            return
        dws = session.get("donor_ws")
        if dws and not dws.close_code:
            try:
                await send(dws, {"type": "data", "session_id": session_id, "data": payload})
            except Exception:
                await cleanup_session(session_id, "donor write failed")
        else:
            await cleanup_session(session_id, "donor gone")

    elif t == "close":
        await cleanup_session(msg["session_id"], "consumer closed")

    else:
        logger.debug(f"Consumer unknown msg: {t}")


# ── Main router ────────────────────────────────────────────────
async def handler(websocket):
    """Route to donor or consumer handler."""
    try:
        raw = await asyncio.wait_for(websocket.recv(), timeout=60)
        msg = json.loads(raw)
    except asyncio.TimeoutError:
        await websocket.close(1008, "auth timeout")
        return
    except Exception as e:
        logger.error(f"Handshake error: {e}")
        return

    if msg.get("role") == "donor":
        await handle_donor(websocket, msg)
    else:
        await handle_consumer(websocket, msg)


# ── Entry ──────────────────────────────────────────────────────
async def main():
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", 8765))
    logger.info(f"🚀 Relay server starting on ws://{host}:{port}")
    logger.info(f"   Donors connect with role=donor")
    logger.info(f"   Consumers connect with any other role")
    print("\n╔══════════════════════════════════════╗")
    print("║   Internet Sharer - RELAY SERVER     ║")
    print("╚══════════════════════════════════════╝")

    async with websockets.serve(handler, host, port, ping_interval=30, ping_timeout=10):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
