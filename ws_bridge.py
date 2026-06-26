"""
WebSocket Bridge
================
Verbindet sich mit dem TCP Market Data Server (localhost:9100)
und leitet die Daten per WebSocket an den Browser weiter.

Starten: python ws_bridge.py
"""

import asyncio
import json
import socket
import threading
import queue
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [BRIDGE] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

try:
    import websockets
except ImportError:
    import subprocess, sys
    subprocess.check_call([sys.executable, "-m", "pip", "install", "websockets", "--break-system-packages", "-q"])
    import websockets

# Queue für Thread-safe Kommunikation TCP → WebSocket
tick_queue = queue.Queue(maxsize=1000)

def tcp_reader_thread():
    """Liest TCP-Daten vom Market Data Server in einem eigenen Thread."""
    while True:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect(("localhost", 9100))
                log.info("TCP-Verbindung zum Market Data Server hergestellt.")
                buffer = ""
                while True:
                    chunk = sock.recv(4096).decode("utf-8")
                    if not chunk:
                        break
                    buffer += chunk
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        if line.strip():
                            try:
                                msg = json.loads(line)
                                tick_queue.put_nowait(msg)
                            except json.JSONDecodeError:
                                pass
        except Exception as e:
            log.warning(f"TCP-Verbindung verloren: {e}. Reconnect in 3s...")
            import time; time.sleep(3)

connected_clients = set()

async def ws_handler(websocket):
    """Handler für WebSocket-Clients (Browser)."""
    connected_clients.add(websocket)
    log.info(f"Browser verbunden. Aktive Clients: {len(connected_clients)}")
    try:
        await websocket.wait_closed()
    finally:
        connected_clients.discard(websocket)
        log.info(f"Browser getrennt. Aktive Clients: {len(connected_clients)}")

async def broadcast_loop():
    """Leitet Ticks aus der Queue an alle WebSocket-Clients weiter."""
    while True:
        try:
            # Non-blocking check
            msg = tick_queue.get_nowait()
            if connected_clients:
                data = json.dumps(msg)
                await asyncio.gather(
                    *[ws.send(data) for ws in list(connected_clients)],
                    return_exceptions=True
                )
        except queue.Empty:
            await asyncio.sleep(0.01)

async def main():
    log.info("WebSocket Bridge startet auf ws://localhost:8765")
    log.info("Stelle sicher dass tcp_server.py läuft (python server/tcp_server.py)")

    # TCP Reader in eigenem Thread
    t = threading.Thread(target=tcp_reader_thread, daemon=True)
    t.start()

    async with websockets.serve(ws_handler, "localhost", 8765):
        await broadcast_loop()

if __name__ == "__main__":
    asyncio.run(main())
