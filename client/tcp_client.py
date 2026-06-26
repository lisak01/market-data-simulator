"""
Market Data TCP Client
=======================
Verbindet sich mit dem Market Data Server und verarbeitet eingehende Tick-Daten.

Features:
- Empfang von Echtzeit-Kursdaten via TCP
- Berechnung von gleitendem Durchschnitt (Moving Average)
- Einfache Anomalie-Erkennung (große Kurssprünge)
- Statistiken pro Instrument
- Saubere Fehlerbehandlung und Reconnect-Logik
"""

import socket
import json
import logging
import time
from collections import defaultdict, deque
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CLIENT] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Konfiguration ──────────────────────────────────────────────────────────────
SERVER_HOST = "localhost"
SERVER_PORT = 9100
RECONNECT_DELAY = 3      # Sekunden bis zum nächsten Verbindungsversuch
MA_WINDOW = 20           # Fenster für gleitenden Durchschnitt (20 Ticks)
ANOMALY_THRESHOLD = 0.02 # 2% Kurssprung gilt als Anomalie


class MarketDataProcessor:
    """
    Verarbeitet eingehende Marktdaten und berechnet Echtzeit-Statistiken.
    
    In echten Trading-Systemen übernimmt diese Logik oft ein
    Complex Event Processing (CEP) System wie ESPER oder Kafka Streams.
    """

    def __init__(self):
        # Gleitende Preisfenster pro Instrument (für Moving Average)
        self.price_windows: dict[str, deque] = defaultdict(
            lambda: deque(maxlen=MA_WINDOW)
        )
        # Statistiken pro Instrument
        self.stats: dict[str, dict] = defaultdict(lambda: {
            "tick_count": 0,
            "min_price": float("inf"),
            "max_price": float("-inf"),
            "last_price": None,
            "anomalies": 0,
        })
        self.total_ticks = 0

    def process_tick(self, msg: dict) -> None:
        """
        Verarbeitet einen einzelnen Marktdaten-Tick.
        
        Führt aus:
        1. Statistiken aktualisieren
        2. Gleitenden Durchschnitt berechnen
        3. Anomalie-Erkennung
        """
        if msg.get("type") != "TICK":
            return

        symbol = msg["symbol"]
        price = msg["last"]
        
        stat = self.stats[symbol]
        window = self.price_windows[symbol]

        # Anomalie-Erkennung: Großer Kurssprung?
        if stat["last_price"] is not None:
            change_pct = abs(price - stat["last_price"]) / stat["last_price"]
            if change_pct > ANOMALY_THRESHOLD:
                stat["anomalies"] += 1
                log.warning(
                    f"⚠️  ANOMALIE {symbol}: "
                    f"{stat['last_price']:.2f} → {price:.2f} "
                    f"({change_pct * 100:.2f}%)"
                )

        # Statistiken aktualisieren
        stat["tick_count"] += 1
        stat["last_price"] = price
        stat["min_price"] = min(stat["min_price"], price)
        stat["max_price"] = max(stat["max_price"], price)

        # Gleitenden Durchschnitt berechnen
        window.append(price)
        ma = sum(window) / len(window)

        self.total_ticks += 1

        # Ausgabe alle 10 Ticks pro Instrument
        if stat["tick_count"] % 10 == 0:
            log.info(
                f"{symbol:6s} | "
                f"Preis: {price:10.4f} | "
                f"MA({MA_WINDOW}): {ma:10.4f} | "
                f"Ticks: {stat['tick_count']:5d} | "
                f"Anomalien: {stat['anomalies']:3d}"
            )

    def print_summary(self) -> None:
        """Gibt eine Zusammenfassung aller Instrumente aus."""
        print("\n" + "=" * 70)
        print(f"{'MARKTDATEN-ZUSAMMENFASSUNG':^70}")
        print("=" * 70)
        print(f"{'Symbol':<8} {'Letzter Kurs':>14} {'Min':>12} {'Max':>12} {'Ticks':>8} {'Anomalien':>10}")
        print("-" * 70)
        for symbol, stat in sorted(self.stats.items()):
            if stat["last_price"] is not None:
                print(
                    f"{symbol:<8} "
                    f"{stat['last_price']:>14.4f} "
                    f"{stat['min_price']:>12.4f} "
                    f"{stat['max_price']:>12.4f} "
                    f"{stat['tick_count']:>8} "
                    f"{stat['anomalies']:>10}"
                )
        print("=" * 70)
        print(f"Gesamt: {self.total_ticks} Ticks verarbeitet")
        print()


def receive_messages(sock: socket.socket):
    """
    Generator der zeilenweise JSON-Nachrichten vom Server liest.
    
    Newline-delimited JSON (NDJSON): jede Zeile ist ein vollständiges
    JSON-Objekt. Einfach und effizient für Streaming-Protokolle.
    """
    buffer = ""
    while True:
        chunk = sock.recv(4096).decode("utf-8")
        if not chunk:
            raise ConnectionError("Server hat die Verbindung geschlossen.")
        
        buffer += chunk
        while "\n" in buffer:
            line, buffer = buffer.split("\n", 1)
            if line.strip():
                yield json.loads(line)


def run_client() -> None:
    """
    Hauptschleife des Clients mit automatischer Reconnect-Logik.
    
    In Produktionssystemen ist Reconnect-Handling kritisch —
    Netzwerkausfälle sind normal und der Client muss robust damit umgehen.
    """
    processor = MarketDataProcessor()
    
    log.info(f"Verbinde mit Market Data Server {SERVER_HOST}:{SERVER_PORT}...")
    
    attempt = 0
    while True:
        try:
            attempt += 1
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((SERVER_HOST, SERVER_PORT))
                log.info(f"✅ Verbunden! (Versuch {attempt})")
                attempt = 0

                for msg in receive_messages(sock):
                    if msg.get("type") == "HELLO":
                        log.info(
                            f"Server: {msg['server']} | "
                            f"Instrumente: {', '.join(msg['instruments'])}"
                        )
                    else:
                        processor.process_tick(msg)

        except ConnectionRefusedError:
            log.warning(f"Server nicht erreichbar. Nächster Versuch in {RECONNECT_DELAY}s...")
        except ConnectionError as e:
            log.warning(f"Verbindung verloren: {e}. Reconnect in {RECONNECT_DELAY}s...")
        except KeyboardInterrupt:
            log.info("Client wird beendet...")
            processor.print_summary()
            break
        
        time.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    run_client()
