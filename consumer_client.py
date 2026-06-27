#!/usr/bin/env python3
"""
Internet Sharer - Consumer Client
Use someone else's shared internet connection.
Creates a local SOCKS5 proxy on port 1080 that tunnels through a donor.
"""

import asyncio
import json
import logging
import os
import struct
import sys

try:
    import websockets
except ImportError:
    print("Missing websockets library. Run: pip install websockets")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("consumer")

# ── Config ─────────────────────────────────────────────────────
RELAY_URL = os.environ.get("RELAY_URL", "ws://localhost:8765")
SOCKS_HOST = os.environ.get("SOCKS_HOST", "127.0.0.1")
SOCKS_PORT = int(os.environ.get("SOCKS_PORT", 1080))

# ── SOCKS5 constants ───────────────────────────────────────────
SOCKS5_VER = 0x05
CMD_CONNECT = 0x01
ATYP_IPV4 = 0x01
ATYP_DOMAIN = 0x03
ATYP_IPV6 = 0x04
REPLY_SUCCESS = 0x00
REPLY_FAILURE = 0x01


# ── SOCKS5 helpers ─────────────────────────────────────────────
async def socks5_handshake(reader, writer):
    """Perform SOCKS5 handshake, return (host, port)."""
    # Auth negotiation
    hdr = await reader.readexactly(2)
    ver, nmethods = struct.unpack("!BB", hdr)
    if ver != SOCKS5_VER:
        raise ValueError(f"Bad SOCKS version: {ver}")
    methods = await reader.readexactly(nmethods)
    if 0x00 not in methods:
        writer.write(struct.pack("!BB", SOCKS5_VER, 0xFF)); await writer.drain()
        raise ValueError("Auth required, not supported")
    writer.write(struct.pack("!BB", SOCKS5_VER, 0x00)); await writer.drain()

    # Request
    hdr = await reader.readexactly(4)
    ver, cmd, rsv, atyp = struct.unpack("!BBBB", hdr)
    if ver != SOCKS5_VER:
        raise ValueError(f"Bad SOCKS version in req: {ver}")
    if cmd != CMD_CONNECT:
        await _reply_fail(writer, REPLY_FAILURE)
        raise ValueError(f"Unsupported cmd: {cmd}")

    if atyp == ATYP_IPV4:
        b = await reader.readexactly(4)
        host = ".".join(str(x) for x in b)
    elif atyp == ATYP_DOMAIN:
        n = (await reader.readexactly(1))[0]
        host = (await reader.readexactly(n)).decode()
    elif atyp == ATYP_IPV6:
        b = await reader.readexactly(16)
        host = ":".join(f"{b[i]:02x}{b[i+1]:02x}" for i in range(0, 16, 2))
    else:
        await _reply_fail(writer, REPLY_FAILURE)
        raise ValueError(f"Bad atyp: {atyp}")

    port = struct.unpack("!H", await reader.readexactly(2))[0]
    return host, port


async def socks5_reply_ok(writer):
    writer.write(struct.pack("!BBBB", SOCKS5_VER, REPLY_SUCCESS, 0x00, ATYP_IPV4) +
                 b"\x00\x00\x00\x00\x00\x00")
    await writer.drain()


async def _reply_fail(writer, code=REPLY_FAILURE):
    try:
        writer.write(struct.pack("!BBBB", SOCKS5_VER, code, 0x00, ATYP_IPV4) +
                     b"\x00\x00\x00\x00\x00\x00")
        await writer.drain()
    except Exception:
        pass


# ── Per-session state ──────────────────────────────────────────
# session_id -> asyncio.Queue for incoming data from relay
session_queues: dict[str, asyncio.Queue] = {}
pending_sessions: dict[str, asyncio.Future] = {}  # key = f"{host}:{port}@donor"


# ── SOCKS5 handler ─────────────────────────────────────────────
async def handle_socks_client(reader, writer, ws, donor_id):
    """Handle one SOCKS5 client connection by tunneling via donor."""
    peer = writer.get_extra_info("peername", ("?", 0))
    logger.info(f"SOCKS client: {peer}")

    try:
        host, port = await socks5_handshake(reader, writer)
    except (asyncio.IncompleteReadError, ValueError) as e:
        logger.debug(f"SOCKS handshake fail {peer}: {e}")
        writer.close()
        return

    logger.info(f"↗ CONNECT {host}:{port} via donor {donor_id}")

    # Send connect request to relay
    connect_key = f"{host}:{port}@{donor_id}"
    future = asyncio.get_event_loop().create_future()
    pending_sessions[connect_key] = future

    await ws.send(json.dumps({
        "type": "connect", "donor_id": donor_id, "host": host, "port": port,
    }))

    # Wait for session_ready
    try:
        result = await asyncio.wait_for(future, timeout=25)
        session_id = result["session_id"]
    except asyncio.TimeoutError:
        logger.error(f"Timeout connecting to {host}:{port} via donor")
        await _reply_fail(writer)
        writer.close()
        pending_sessions.pop(connect_key, None)
        return
    except Exception as e:
        logger.error(f"Connect error: {e}")
        await _reply_fail(writer)
        writer.close()
        pending_sessions.pop(connect_key, None)
        return

    # Tell SOCKS client we're connected (optimistic)
    await socks5_reply_ok(writer)

    # Create queue for this session
    queue: asyncio.Queue = asyncio.Queue()
    session_queues[session_id] = queue

    # Pipe data
    async def socks_to_ws():
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                await ws.send(json.dumps({
                    "type": "data", "session_id": session_id, "data": data.hex(),
                }))
        except Exception:
            pass
        finally:
            await queue.put(None)  # EOF

    async def ws_to_socks():
        try:
            while True:
                data = await queue.get()
                if data is None:
                    break
                writer.write(data)
                await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    tasks = [asyncio.create_task(socks_to_ws()), asyncio.create_task(ws_to_socks())]
    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        if not t.done():
            t.cancel()

    # Cleanup
    session_queues.pop(session_id, None)
    try:
        await ws.send(json.dumps({"type": "close", "session_id": session_id}))
    except Exception:
        pass
    logger.info(f"✓ Session {session_id} closed ({host}:{port})")


# ── Relay message handler ──────────────────────────────────────
async def handle_relay_messages(ws):
    """Process all incoming WebSocket messages from relay."""
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            continue

        t = msg.get("type")

        if t == "donors":
            # Handled separately during donor selection
            pass

        elif t == "session_ready":
            # Resolve pending connect future
            # We match by iterating — find the right pending one
            for key, fut in list(pending_sessions.items()):
                if not fut.done():
                    fut.set_result({"session_id": msg["session_id"]})
                    break

        elif t == "connect_ack":
            logger.debug(f"Donor confirmed connection: {msg.get('session_id')}")

        elif t == "data":
            sid = msg["session_id"]
            queue = session_queues.get(sid)
            if queue:
                try:
                    queue.put_nowait(bytes.fromhex(msg["data"]))
                except (ValueError, AttributeError):
                    logger.warning(f"Bad hex data for {sid}")
            else:
                logger.debug(f"Data for unknown session {sid}")

        elif t == "close":
            sid = msg["session_id"]
            queue = session_queues.get(sid)
            if queue:
                queue.put_nowait(None)

        elif t == "error":
            sid = msg.get("session_id", "?")
            err = msg.get("message", "unknown")
            logger.warning(f"Relay error [{sid}]: {err}")
            # Resolve pending if matches
            for key, fut in list(pending_sessions.items()):
                if not fut.done():
                    fut.set_exception(Exception(err))
                    break

        else:
            logger.debug(f"Msg: {t}")


# ── Donor selection ────────────────────────────────────────────
async def fetch_donors(ws) -> list:
    """Request donor list and wait for response."""
    future = asyncio.get_event_loop().create_future()

    async def waiter():
        async for raw in ws:
            msg = json.loads(raw)
            if msg.get("type") == "donors":
                future.set_result(msg["donors"])
                return
            elif msg.get("type") == "error":
                future.set_exception(Exception(msg.get("message")))
                return

    waiter_task = asyncio.create_task(waiter())
    await ws.send(json.dumps({"type": "list_donors"}))

    try:
        return await asyncio.wait_for(future, timeout=10)
    except asyncio.TimeoutError:
        return []
    finally:
        waiter_task.cancel()


def pick_donor_ui(donors_list: list) -> str | None:
    if not donors_list:
        print("❌ No donors available.")
        return None
    print("\n📡 Available Donors:")
    print("─" * 50)
    for i, d in enumerate(donors_list, 1):
        name = d.get("name", d["id"])
        print(f"  {i}. {name}")
    print("─" * 50)
    while True:
        try:
            c = input(f"Select donor (1-{len(donors_list)}): ").strip()
            idx = int(c) - 1
            if 0 <= idx < len(donors_list):
                return donors_list[idx]["id"]
        except (ValueError, IndexError):
            pass
        print(f"Enter 1-{len(donors_list)}:")


# ── Main ───────────────────────────────────────────────────────
async def run_consumer(donor_id: str = None):
    async with websockets.connect(RELAY_URL, ping_interval=30, ping_timeout=10) as ws:
        print(f"✅ Connected to relay: {RELAY_URL}")

        # ── Donor selection ──
        if not donor_id:
            donors_list = await fetch_donors(ws)
            donor_id = pick_donor_ui(donors_list)

        if not donor_id:
            print("❌ No donor selected. Exiting.")
            return

        print(f"\n🎯 Using donor: {donor_id}")

        # ── Start relay message handler ──
        msg_task = asyncio.create_task(handle_relay_messages(ws))

        # ── Start SOCKS5 server ──
        async def socks_on_connect(reader, writer):
            await handle_socks_client(reader, writer, ws, donor_id)

        socks_server = await asyncio.start_server(socks_on_connect, SOCKS_HOST, SOCKS_PORT)

        print(f"\n🚀 SOCKS5 proxy running on {SOCKS_HOST}:{SOCKS_PORT}")
        print(f"   📋 Configure your browser/app:")
        print(f"      Proxy type: SOCKS5")
        print(f"      Host:       {SOCKS_HOST}")
        print(f"      Port:       {SOCKS_PORT}")
        print(f"      DNS:        Remote (or use proxy DNS)")
        print(f"\n   Press Ctrl+C to stop\n")

        try:
            await socks_server.serve_forever()
        except asyncio.CancelledError:
            pass
        finally:
            socks_server.close()
            msg_task.cancel()


def main():
    print("╔══════════════════════════════════════════╗")
    print("║     Internet Sharer — CONSUMER           ║")
    print("║     Use someone else's internet          ║")
    print("╚══════════════════════════════════════════╝")
    print(f"Relay: {RELAY_URL}\n")

    donor_id = os.environ.get("DONOR_ID")
    try:
        asyncio.run(run_consumer(donor_id))
    except KeyboardInterrupt:
        print("\nShutting down...")
        sys.exit(0)


if __name__ == "__main__":
    main()
