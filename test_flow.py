#!/usr/bin/env python3
"""
Test script for Internet Sharer.
Tests: relay server, donor registration, consumer listing, and HTTP tunnel.
"""

import asyncio
import json
import sys
import time

try:
    import websockets
except ImportError:
    print("❌ Missing websockets. Run: pip install websockets")
    sys.exit(1)

RELAY = "ws://localhost:8765"
PASS = 0
FAIL = 0


async def test_donor_registration():
    """Test donor registration and return (donor_id, ws)."""
    global PASS, FAIL
    print(f"\n{'='*50}")
    print("🧪 TEST 1: Donor Registration")
    print(f"{'='*50}")

    try:
        ws = await websockets.connect(RELAY)
        await ws.send(json.dumps({
            "role": "donor",
            "type": "register",
            "metadata": {"name": "TestDonor"},
        }))
        resp = json.loads(await ws.recv())
        assert resp["type"] == "registered"
        did = resp["donor_id"]
        print(f"  ✅ Donor registered! ID: {did}")
        PASS += 1
        return did, ws
    except Exception as e:
        print(f"  ❌ FAIL: {e}")
        FAIL += 1
        return None, None


async def donor_session_handler(donor_ws, session_id, host, port):
    """Open TCP, pipe data. Uses queue for incoming WS data."""
    print(f"     [donor] Opening TCP to {host}:{port} for {session_id}")
    queue: asyncio.Queue = asyncio.Queue()

    # Register this session's queue globally so the message dispatcher
    # can route "data" messages to it
    session_queues[session_id] = queue

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=10
        )
        await donor_ws.send(json.dumps({
            "type": "connect_ack", "session_id": session_id,
        }))
        print(f"     [donor] Connected to {host}:{port}")

        # TCP -> WebSocket (response back to consumer)
        async def tcp_to_ws():
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                await donor_ws.send(json.dumps({
                    "type": "data", "session_id": session_id, "data": data.hex(),
                }))
            await queue.put(None)  # EOF signal

        # Queue -> TCP (HTTP request from consumer)
        async def ws_to_tcp():
            while True:
                data = await queue.get()
                if data is None:
                    break
                writer.write(data)
                await writer.drain()

        tasks = [
            asyncio.create_task(tcp_to_ws()),
            asyncio.create_task(ws_to_tcp()),
        ]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in tasks:
            if not t.done():
                t.cancel()
        writer.close()

    except Exception as e:
        print(f"     [donor] Error: {e}")
    finally:
        session_queues.pop(session_id, None)
        try:
            await donor_ws.send(json.dumps({
                "type": "close", "session_id": session_id,
            }))
        except Exception:
            pass


# Global: session_id -> Queue for incoming data from relay
session_queues: dict[str, asyncio.Queue] = {}


async def donor_message_dispatcher(donor_ws):
    """Read all messages from donor_ws and dispatch to session handlers."""
    try:
        async for raw in donor_ws:
            msg = json.loads(raw)
            t = msg.get("type")

            if t == "connect":
                # Spawn a handler for this session
                asyncio.create_task(
                    donor_session_handler(
                        donor_ws, msg["session_id"], msg["host"], msg["port"]
                    )
                )

            elif t == "data":
                # Route data to the right session's queue
                sid = msg["session_id"]
                q = session_queues.get(sid)
                if q:
                    q.put_nowait(bytes.fromhex(msg["data"]))

            elif t == "close":
                sid = msg["session_id"]
                q = session_queues.get(sid)
                if q:
                    await q.put(None)

            elif t == "pong":
                pass

            else:
                print(f"     [donor] Unknown msg: {t}")

    except Exception as e:
        print(f"     [donor] Dispatcher error: {e}")


async def test_consumer_listing(donor_id):
    """Test consumer can list donors."""
    global PASS, FAIL
    print(f"\n{'='*50}")
    print("🧪 TEST 2: Consumer Lists Donors")
    print(f"{'='*50}")

    try:
        async with websockets.connect(RELAY) as ws:
            await ws.send(json.dumps({"type": "list_donors"}))
            resp = json.loads(await ws.recv())
            assert resp["type"] == "donors"
            donors = resp["donors"]
            print(f"  ✅ Got donor list: {len(donors)} donor(s)")
            found = any(d["id"] == donor_id for d in donors)
            assert found, f"Donor {donor_id} not in list!"
            print(f"  ✅ Our donor is in the list!")
            PASS += 1
    except Exception as e:
        print(f"  ❌ FAIL: {e}")
        FAIL += 1


async def test_http_tunnel(donor_id, donor_ws):
    """Test HTTP request through donor tunnel."""
    global PASS, FAIL
    print(f"\n{'='*50}")
    print("🧪 TEST 3: HTTP GET via Donor Tunnel")
    print(f"{'='*50}")

    # Start donor message dispatcher in background
    dispatcher_task = asyncio.create_task(donor_message_dispatcher(donor_ws))

    try:
        async with websockets.connect(RELAY) as consumer_ws:
            # 1. Consumer sends connect request
            await consumer_ws.send(json.dumps({
                "type": "connect", "donor_id": donor_id,
                "host": "example.com", "port": 80,
            }))

            # 2. Wait for session_ready
            resp = json.loads(await consumer_ws.recv())
            assert resp["type"] == "session_ready"
            session_id = resp["session_id"]
            print(f"  ✅ Session created: {session_id}")

            # 3. Wait for connect_ack (donor connected to TCP)
            ack = json.loads(await consumer_ws.recv())
            assert ack["type"] == "connect_ack"
            print(f"  ✅ Donor connected to target")

            # 4. Send HTTP GET
            http_req = (
                b"GET / HTTP/1.1\r\n"
                b"Host: example.com\r\n"
                b"Connection: close\r\n"
                b"User-Agent: InternetSharer-Test\r\n"
                b"\r\n"
            )
            await consumer_ws.send(json.dumps({
                "type": "data", "session_id": session_id, "data": http_req.hex(),
            }))
            print(f"  ✅ Sent HTTP request")

            # 5. Collect response
            response_data = b""
            while True:
                raw = await asyncio.wait_for(consumer_ws.recv(), timeout=20)
                msg = json.loads(raw)
                if msg["type"] == "data":
                    chunk = bytes.fromhex(msg["data"])
                    response_data += chunk
                    print(f"     Got chunk: {len(chunk)} bytes")
                elif msg["type"] == "close":
                    print(f"     Session closed by relay")
                    break
                elif msg["type"] == "error":
                    print(f"  ❌ Relay error: {msg.get('message')}")
                    FAIL += 1
                    return
                else:
                    print(f"     Consumer msg: {msg['type']}")

            if response_data:
                status_line = response_data.split(b"\r\n")[0].decode()
                print(f"  ✅ Response: {status_line}")
                print(f"  ✅ Total: {len(response_data)} bytes")
                PASS += 1
            else:
                print(f"  ❌ No response data")
                FAIL += 1

    except asyncio.TimeoutError:
        print(f"  ❌ Timeout waiting for response")
        FAIL += 1
    except Exception as e:
        print(f"  ❌ FAIL: {e}")
        import traceback
        traceback.print_exc()
        FAIL += 1
    finally:
        dispatcher_task.cancel()


async def main():
    print("╔══════════════════════════════════════╗")
    print("║   Internet Sharer — TEST SUITE       ║")
    print("╚══════════════════════════════════════╝")
    print(f"Relay server: {RELAY}")

    donor_id, donor_ws = await test_donor_registration()
    if donor_id:
        await test_consumer_listing(donor_id)
        await test_http_tunnel(donor_id, donor_ws)

    if donor_ws:
        await donor_ws.close()

    print(f"\n{'='*50}")
    print("📊 RESULTS")
    print(f"{'='*50}")
    print(f"  ✅ Passed: {PASS}")
    print(f"  ❌ Failed: {FAIL}")
    if FAIL == 0 and PASS > 0:
        print(f"\n  🎉 ALL TESTS PASSED!")
    else:
        print(f"\n  ❌ Some tests failed.")
    print()

    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
