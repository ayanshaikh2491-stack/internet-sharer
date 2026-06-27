#!/usr/bin/env python3
"""
Internet Sharer - Donor Client
Run this on the machine whose internet you want to share.
Connects to the relay server and forwards traffic from consumers to the internet.
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time

try:
    import websockets
except ImportError:
    print("Missing websockets library. Run: pip install websockets")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("donor")

# ── Config ─────────────────────────────────────────────────────
RELAY_URL = os.environ.get("RELAY_URL", "ws://localhost:8765")
DONOR_NAME = os.environ.get("DONOR_NAME", None)  # optional label
RECONNECT_DELAY = 5  # seconds between reconnection attempts

# Active TCP connections keyed by session_id
active_connections: dict[str, asyncio.Task] = {}


# ── TCP tunnel helpers ─────────────────────────────────────────
async def pipe(reader, writer, ws, session_id, direction):
    """Read from one stream and write to another until EOF/error."""
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            if direction == "tcp_to_ws":
                await ws.send(json.dumps({
                    "type": "data",
                    "session_id": session_id,
                    "data": data.hex(),  # send as hex string for binary safety
                }))
            elif direction == "ws_to_tcp":
                writer.write(data)
                await writer.drain()
    except Exception as e:
        logger.debug(f"Pipe {session_id}/{direction}: {e}")
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle_session(ws, session_id: str, host: str, port: int):
    """Open TCP connection and pipe data bidirectionally."""
    try:
        logger.info(f"Opening TCP to {host}:{port} for session {session_id}")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=10,
        )
        logger.info(f"Connected to {host}:{port} for session {session_id}")

        # Notify relay we're connected
        await ws.send(json.dumps({
            "type": "connect_ack",
            "session_id": session_id,
        }))

        # Bidirectional pipes
        task_a = asyncio.create_task(pipe(reader, writer, ws, session_id, "tcp_to_ws"))
        task_b = asyncio.create_task(pipe_ws_to_tcp(ws, writer, session_id))

        done, _ = await asyncio.wait(
            [task_a, task_b],
            return_when=asyncio.FIRST_COMPLETED,
        )
        # Cancel the other
        for t in [task_a, task_b]:
            if not t.done():
                t.cancel()

    except asyncio.TimeoutError:
        logger.error(f"Timeout connecting to {host}:{port}")
        await ws.send(json.dumps({
            "type": "error",
            "session_id": session_id,
            "message": f"Timeout connecting to {host}:{port}",
        }))
    except Exception as e:
        logger.error(f"Session {session_id} error: {e}")
        await ws.send(json.dumps({
            "type": "error",
            "session_id": session_id,
            "message": str(e),
        }))
    finally:
        # Clean up
        active_connections.pop(session_id, None)
        try:
            await ws.send(json.dumps({
                "type": "close",
                "session_id": session_id,
            }))
        except Exception:
            pass


async def pipe_ws_to_tcp(ws, writer, session_id):
    """Receive data messages from WebSocket and write to TCP."""
    # We can't use the main ws message loop, so we need a different approach.
    # Instead, this is handled by the main message loop dispatching to buffers.
    # We'll use a queue-based approach.
    pass  # See note below


# ── Revised approach: use a per-session queue ──────────────────
# Instead of trying to share the WS connection, we'll have the main loop
# dispatch data messages to per-session queues.

session_queues: dict[str, asyncio.Queue] = {}


async def handle_session_v2(ws, session_id: str, host: str, port: int):
    """Open TCP connection and pipe data bidirectionally using a queue."""
    queue: asyncio.Queue = asyncio.Queue()
    session_queues[session_id] = queue

    try:
        logger.info(f"Opening TCP to {host}:{port} for session {session_id}")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=10,
        )
        logger.info(f"Connected to {host}:{port} for session {session_id}")

        await ws.send(json.dumps({
            "type": "connect_ack",
            "session_id": session_id,
        }))

        async def tcp_to_ws():
            """Read from TCP, send to relay via WebSocket."""
            try:
                while True:
                    data = await reader.read(65536)
                    if not data:
                        break
                    await ws.send(json.dumps({
                        "type": "data",
                        "session_id": session_id,
                        "data": data.hex(),
                    }))
            except Exception as e:
                logger.debug(f"tcp_to_ws {session_id}: {e}")
            finally:
                await queue.put(None)  # signal EOF

        async def ws_to_tcp():
            """Read from queue, write to TCP."""
            try:
                while True:
                    data = await queue.get()
                    if data is None:
                        break
                    writer.write(data)
                    await writer.drain()
            except Exception as e:
                logger.debug(f"ws_to_tcp {session_id}: {e}")
            finally:
                try:
                    writer.close()
                except Exception:
                    pass

        tasks = [
            asyncio.create_task(tcp_to_ws()),
            asyncio.create_task(ws_to_tcp()),
        ]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in tasks:
            if not t.done():
                t.cancel()

    except asyncio.TimeoutError:
        logger.error(f"Timeout connecting to {host}:{port}")
        await safe_send(ws, {
            "type": "error",
            "session_id": session_id,
            "message": f"Timeout connecting to {host}:{port}",
        })
    except Exception as e:
        logger.error(f"Session {session_id} error: {e}")
        await safe_send(ws, {
            "type": "error",
            "session_id": session_id,
            "message": str(e),
        })
    finally:
        session_queues.pop(session_id, None)
        active_connections.pop(session_id, None)
        await safe_send(ws, {"type": "close", "session_id": session_id})


async def safe_send(ws, data: dict):
    """Send JSON safely, ignoring errors."""
    try:
        await ws.send(json.dumps(data))
    except Exception:
        pass


# ── Main donor logic ──────────────────────────────────────────
async def run_donor():
    """Connect to relay and handle commands."""
    reconnect = True

    while reconnect:
        try:
            logger.info(f"Connecting to relay: {RELAY_URL}")
            async with websockets.connect(RELAY_URL) as ws:
                # Register as donor
                meta = {}
                if DONOR_NAME:
                    meta["name"] = DONOR_NAME

                await ws.send(json.dumps({
                    "role": "donor",
                    "type": "register",
                    "metadata": meta,
                    "ts": time.time(),
                }))

                # Wait for registration confirmation
                resp = await ws.recv()
                data = json.loads(resp)
                if data.get("type") == "registered":
                    donor_id = data["donor_id"]
                    logger.info(f"✅ Registered as donor! ID: {donor_id}")
                    logger.info(f"   Relay: {RELAY_URL}")
                    logger.info("   Waiting for connection requests...")
                else:
                    logger.warning(f"Unexpected response: {data}")

                # Main message loop
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue

                    # ── Incoming connection request ──
                    if msg.get("type") == "connect":
                        session_id = msg["session_id"]
                        host = msg["host"]
                        port = msg["port"]

                        if session_id in active_connections:
                            logger.warning(f"Session {session_id} already active, ignoring")
                            continue

                        task = asyncio.create_task(
                            handle_session_v2(ws, session_id, host, port)
                        )
                        active_connections[session_id] = task

                    # ── Data for an existing session ──
                    elif msg.get("type") == "data":
                        session_id = msg["session_id"]
                        payload_hex = msg["data"]
                        queue = session_queues.get(session_id)
                        if queue:
                            try:
                                data_bytes = bytes.fromhex(payload_hex)
                                await queue.put(data_bytes)
                            except ValueError:
                                logger.warning(f"Invalid hex data for {session_id}")
                        else:
                            logger.warning(f"No queue for session {session_id}")

                    # ── Close session ──
                    elif msg.get("type") == "close":
                        session_id = msg["session_id"]
                        queue = session_queues.get(session_id)
                        if queue:
                            await queue.put(None)  # signal EOF
                        task = active_connections.get(session_id)
                        if task and not task.done():
                            task.cancel()

                    # ── Pong ──
                    elif msg.get("type") == "pong":
                        pass  # heartbeat ok

                    else:
                        logger.debug(f"Unknown msg: {msg.get('type')}")

        except websockets.exceptions.ConnectionClosed:
            logger.warning(f"Connection lost. Reconnecting in {RECONNECT_DELAY}s...")
        except ConnectionRefusedError:
            logger.warning(f"Cannot connect to relay. Retrying in {RECONNECT_DELAY}s...")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")

        if reconnect:
            logger.info(f"Reconnecting in {RECONNECT_DELAY}s...")
            await asyncio.sleep(RECONNECT_DELAY)


# ── Entry ──────────────────────────────────────────────────────
def main():
    print("╔══════════════════════════════════════╗")
    print("║     Internet Sharer - DONOR          ║")
    print("║     Share your internet with others  ║")
    print("╚══════════════════════════════════════╝")
    print(f"Relay: {RELAY_URL}")
    print("Press Ctrl+C to stop\n")

    try:
        asyncio.run(run_donor())
    except KeyboardInterrupt:
        print("\nShutting down...")
        sys.exit(0)


if __name__ == "__main__":
    main()
