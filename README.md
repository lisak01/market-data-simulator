# Market Data Simulator

Echtzeit-Marktdaten-System über TCP/UDP — demonstriert Low-Latency Backend-Architektur im Kontext der Marktdatenverteilung, angelehnt an reale Börsen-Feeds wie Deutsche Börse T7.

**Stack:** Python · C++ (POSIX Sockets) · TCP/UDP · Docker · WebSocket · Chart.js

![](1.png)

![](2.png)

---

## Architektur

```
┌──────────────────┐   TCP/IP (Port 9100)   ┌─────────────────┐   WebSocket   ┌──────────────────┐
│  tcp_server.py   │ ─────────────────────▶ │  ws_bridge.py   │ ────────────▶ │ market-dashboard │
│  (Market Feed)   │                        │  (TCP→WS Proxy) │               │ (Live Dashboard) │
└──────────────────┘                        └─────────────────┘               └──────────────────┘
         │
         │ UDP (Port 9001, 200ms)
         ▼
┌──────────────────┐
│ udp_receiver     │  ← C++ / POSIX Sockets
│ (C++/POSIX)      │
└──────────────────┘
```

- **TCP Server** — kontinuierlicher OHLCV-Feed, Multi-Threading, concurrent Client-Handling
- **UDP Server** — Low-Latency Broadcast-Feed (200ms Intervall)
- **C++ UDP Receiver** — POSIX Sockets, JSON-Parser, Moving Average, Anomalie-Erkennung
- **WebSocket Bridge** — übersetzt TCP-Stream in WebSocket für Browser
- **Live Dashboard** — BUY/SELL/WATCH Signale, Factor Breakdown, Echtzeit-Chart

---

## Protokoll (OHLCV / newline-delimited JSON)

Standard in Finanzdaten — analog zu FIX-Protokoll und Deutsche Börse T7:

```json
{
  "type":      "TICK",
  "symbol":    "DAX",
  "timestamp": "2025-06-26T01:00:46.521Z",
  "bid":       18581.50,
  "ask":       18582.50,
  "last":      18582.00,
  "volume":    4821,
  "sequence":  1750899646521
}
```

**Instrumente:** DAX · SAP · BAYN · XETR · EUREX

---

## Quickstart

**Voraussetzungen:** Python 3.11+, clang++ (macOS: bereits installiert)

```bash
git clone https://github.com/lisak01/market-data-simulator
cd market-data-simulator
python -m venv venv && source venv/bin/activate
(gerade leer) pip install -r requirements.txt
pip install websockets
```

**Terminal 1 — TCP Server:**
```bash
python server/tcp_server.py
# → Market Data Server gestartet auf 0.0.0.0:9100
```

![](Terminal1.png)


**Terminal 2 — WebSocket Bridge:**
```bash
python ws_bridge.py
# → TCP-Verbindung zum Market Data Server hergestellt
```

![](Terminal2.png)


**Terminal 3 — Dashboard öffnen:**
```bash
open market-dashboard.html
```

**Terminal 4 — UDP Server:**
```bash
python server/udp_server.py
# → UDP Broadcast Server gestartet → 127.0.0.1:9001
```

![](Terminal4.png)


**Terminal 5 — C++ Receiver kompilieren & starten:**
```bash
clang++ -std=c++17 -O2 -o udp_receiver udp_receiver.cpp
./udp_receiver
# → [UDP] Receiver bound to 0.0.0.0:9001 – waiting for data...
# → [TICK]  DAX     last=  18582.00  MA20=  18559.30  spread=0.5000  ticks=10
```

![](Terminal5.png)


**Oder mit Docker:**
```bash
docker-compose up
```

---

## C++ UDP Receiver — technische Details

Der Receiver implementiert einen vollständigen UDP-Stack in C++ mit POSIX Sockets:

```cpp
// Kritisch auf macOS: INADDR_ANY statt inet_addr("127.0.0.1")
// Grund: macOS routet Loopback-Pakete über lo0 — ein Socket der explizit
// an 127.0.0.1 gebunden ist empfängt diese nicht zuverlässig.
// INADDR_ANY (0.0.0.0) bindet an alle Interfaces inkl. lo0.
addr.sin_addr.s_addr = htonl(INADDR_ANY);
```

Features:
- JSON-Parser ohne externe Libraries (pure C++17)
- Moving Average (MA20) in Echtzeit
- Anomalie-Erkennung bei Preissprüngen >0.5%
- Tick-Statistiken pro Instrument

---

## Features

| Feature | Beschreibung |
|---|---|
| Multi-Client TCP | Mehrere Clients gleichzeitig, Thread-per-Connection |
| UDP Broadcast | 200ms Low-Latency Feed |
| Anomalie-Erkennung | Preissprünge >0.5% werden geflaggt |
| Moving Average | MA20 in Echtzeit (TCP + C++) |
| Sequenznummern | Reihenfolge-Garantie wie in echten Börsen-Feeds |
| BUY/SELL/WATCH | Score-basiertes Signal (Momentum, MA, Volatilität, Spread) |
| Docker | Vollständige Containerisierung mit Docker Compose (IaC) |

---

## Projektstruktur

```
market-data-simulator/
├── server/
│   ├── tcp_server.py        # TCP Market Data Server (Port 9100)
│   └── udp_server.py        # UDP Broadcast Server (Port 9001)
├── client/
│   ├── tcp_client.py        # TCP Client mit Live-Statistiken
├── udp_receiver.cpp         # UDP Receiver in C++ (POSIX Sockets)
├── ws_bridge.py             # WebSocket Bridge (TCP → Browser)
├── market-dashboard.html    # Live Dashboard (HTML/JS/Chart.js)
├── docker-compose.yml       # Container Orchestrierung
└── requirements.txt
```

---

## Bezug zur Marktdatenverteilung

Dieses Projekt demonstriert Kernkonzepte aus dem Bereich **Market Data Distribution**:

- **Low-Latency Feed-Architektur** — TCP für zuverlässige Verbindungen, UDP für zeitkritische Broadcasts
- **Concurrent Client Handling** — Thread-per-Client wie in realen Feed-Systemen
- **OHLCV-Format & Sequenznummern** — Industriestandard (FIX, ITCH, FAST), Grundlage für Gap-Detection
- **C++ POSIX Sockets** — plattformnahe Netzwerkprogrammierung wie in produktiven Systemen
- **IaC mit Docker Compose** — reproduzierbare Deployments
