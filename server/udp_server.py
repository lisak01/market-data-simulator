#!/usr/bin/env python3
import socket
import time
import json
import random
from datetime import datetime, timezone

UDP_IP = "127.0.0.1"
UDP_PORT = 9001
INTERVAL = 0.2  # Sekunden

SYMBOLS = ["DAX", "SAP", "BAYN", "XETR", "EUREX"]

def generate_tick(symbol):
    # Simuliere einen realistischen Preis
    base_price = {
        "DAX": 18582.0,
        "SAP": 184.5,
        "BAYN": 45.2,
        "XETR": 98.7,
        "EUREX": 135.0
    }.get(symbol, 100.0)
    price = base_price + random.uniform(-2.0, 2.0)
    return {
        "type": "TICK",
        "symbol": symbol,
        "last": round(price, 2),
        "bid": round(price - 0.5, 2),
        "ask": round(price + 0.5, 2),
        "volume": random.randint(100, 5000),
        "timestamp": datetime.now(timezone.utc).isoformat() + "Z"
    }

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    
    print(f"UDP Server started, sending to {UDP_IP}:{UDP_PORT} every {INTERVAL*1000}ms")

    while True:
        for sym in SYMBOLS:
            msg = json.dumps(generate_tick(sym))
            sock.sendto(msg.encode(), (UDP_IP, UDP_PORT))
            # Kleiner Delay zwischen den Symbolen, damit die Pakete richtig ankommen
            time.sleep(0.01)
        time.sleep(INTERVAL)  # warten, dann nächste Runde

if __name__ == "__main__":
    main()