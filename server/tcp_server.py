"""
Market Data TCP Server
======================
Simuliert einen Echtzeit-Marktdaten-Feed über TCP.

Funktionsweise:
- Der Server lauscht auf eingehende Client-Verbindungen (TCP)
- Jede Verbindung bekommt einen eigenen Thread (concurrent clients)
- Alle 0.5 Sekunden werden simulierte Kursdaten (OHLCV) gesendet
- Datenformat: JSON pro Zeile (newline-delimited JSON)

Typische Anwendung in echten Börsen-Systemen:
- Market Data Distribution (z.B. Deutsche Börse T7)
- Low-Latency Feeds für Trading-Systeme
- Real-Time Price Updates
"""

import socket
import threading
import json
import time
import random
import logging
from datetime import datetime

# ── Logging Setup ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVER] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Konfiguration ──────────────────────────────────────────────────────────────
HOST = "0.0.0.0"   # Lauscht auf allen Interfaces (wichtig für Docker)
PORT = 9100
TICK_INTERVAL = 0.5  # Sekunden zwischen Kursupdates

# ── Simulierte Instrumente ────────────────────────────────────────────────────
# Jedes Instrument hat einen Basispreis, Volatilität und Tickgröße
INSTRUMENTS = {
    "DAX":   {"price": 18500.0, "volatility": 0.0008, "tick_size": 0.5},
    "SAP":   {"price": 185.0,   "volatility": 0.001,  "tick_size": 0.01},
    "BAYN":  {"price": 28.5,    "volatility": 0.0015, "tick_size": 0.01},
    "XETR":  {"price": 15.2,    "volatility": 0.0005, "tick_size": 0.001},
    "EUREX": {"price": 4520.0,  "volatility": 0.0006, "tick_size": 0.25},
}

# Aktuellen Preis pro Instrument speichern (thread-safe mit Lock)
current_prices = {symbol: data["price"] for symbol, data in INSTRUMENTS.items()}
prices_lock = threading.Lock()


def simulate_price_move(symbol: str) -> float:
    """
    Simuliert eine realistische Kursbewegung (Random Walk).
    
    Verwendet einen vereinfachten Geometric Brownian Motion Ansatz:
    neuer_preis = alter_preis * (1 + zufällige_rendite)
    
    In echten Systemen kommen die Preise direkt von der Matching Engine.
    """
    with prices_lock:
        old_price = current_prices[symbol]
        vol = INSTRUMENTS[symbol]["volatility"]
        tick = INSTRUMENTS[symbol]["tick_size"]
        
        # Zufällige prozentuale Änderung basierend auf Volatilität
        change_pct = random.gauss(0, vol)
        new_price = old_price * (1 + change_pct)
        
        # Auf Tickgröße runden (Börsen haben diskrete Preisstufen)
        new_price = round(new_price / tick) * tick
        new_price = max(new_price, tick)  # Preis kann nicht negativ sein
        
        current_prices[symbol] = new_price
        return new_price


def build_market_data_message(symbol: str) -> dict:
    """
    Erstellt eine Marktdaten-Nachricht im OHLCV-Format.
    
    OHLCV = Open, High, Low, Close, Volume
    Dieses Format ist Standard in Finanzdaten (z.B. FIX-Protokoll, ITCH).
    """
    price = simulate_price_move(symbol)
    spread = INSTRUMENTS[symbol]["tick_size"] * random.randint(1, 3)
    
    return {
        "type": "TICK",                          # Nachrichtentyp
        "symbol": symbol,                        # Instrument-ID
        "timestamp": datetime.utcnow().isoformat() + "Z",  # UTC-Timestamp (ISO 8601)
        "bid": round(price - spread / 2, 4),    # Bestes Kaufangebot
        "ask": round(price + spread / 2, 4),    # Bestes Verkaufsangebot
        "last": round(price, 4),                # Letzter Handelspreis
        "volume": random.randint(100, 10000),   # Gehandeltes Volumen
        "sequence": int(time.time() * 1000),   # Sequenznummer (Reihenfolge-Garantie)
    }


def handle_client(conn: socket.socket, addr: tuple) -> None:
    """
    Handler für eine einzelne Client-Verbindung.
    
    Läuft in einem eigenen Thread damit mehrere Clients
    gleichzeitig bedient werden können (concurrent connections).
    
    Protokoll:
    1. Client verbindet sich
    2. Server sendet HELLO-Nachricht mit verfügbaren Instrumenten
    3. Server sendet kontinuierlich Tick-Daten für alle Instrumente
    4. Bei Verbindungsabbruch wird der Thread beendet
    """
    log.info(f"Neue Client-Verbindung: {addr}")
    
    try:
        # HELLO-Nachricht: Client erfährt welche Instrumente verfügbar sind
        hello_msg = {
            "type": "HELLO",
            "server": "MarketDataSimulator v1.0",
            "instruments": list(INSTRUMENTS.keys()),
            "tick_interval_ms": TICK_INTERVAL * 1000,
            "timestamp": datetime.utcnow().isoformat() + "Z",
        }
        _send_message(conn, hello_msg)
        
        # Kontinuierlicher Daten-Stream
        while True:
            for symbol in INSTRUMENTS:
                msg = build_market_data_message(symbol)
                _send_message(conn, msg)
            
            time.sleep(TICK_INTERVAL)
            
    except (BrokenPipeError, ConnectionResetError):
        log.info(f"Client {addr} hat die Verbindung getrennt.")
    except Exception as e:
        log.error(f"Fehler bei Client {addr}: {e}")
    finally:
        conn.close()


def _send_message(conn: socket.socket, data: dict) -> None:
    """
    Sendet eine JSON-Nachricht über TCP.
    
    Newline-delimited JSON (NDJSON) ist ein einfaches, effizientes
    Streaming-Format: jede Zeile ist ein vollständiges JSON-Objekt.
    Der Client kann zeilenweise lesen ohne auf das Nachrichtenende warten.
    """
    msg_bytes = (json.dumps(data) + "\n").encode("utf-8")
    conn.sendall(msg_bytes)


def run_server() -> None:
    """Startet den TCP-Server und wartet auf Verbindungen."""
    
    # SO_REUSEADDR: Port sofort wieder verfügbar nach Neustart
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((HOST, PORT))
        server_sock.listen(10)  # Max. 10 gleichzeitige Verbindungen in der Queue
        
        log.info(f"Market Data Server gestartet auf {HOST}:{PORT}")
        log.info(f"Instrumente: {', '.join(INSTRUMENTS.keys())}")
        log.info(f"Tick-Intervall: {TICK_INTERVAL * 1000:.0f}ms")
        
        while True:
            conn, addr = server_sock.accept()
            # Jeder Client bekommt einen eigenen Thread
            thread = threading.Thread(
                target=handle_client,
                args=(conn, addr),
                daemon=True,  # Thread endet wenn Hauptprogramm endet
            )
            thread.start()


if __name__ == "__main__":
    run_server()
