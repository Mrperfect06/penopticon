# 👁️ PANOPTICON — Real-Time Surveillance & Spatial Visualizer

> **A premium, high-performance cyberpunk control room and spatial architecture visualizer.**
> Monitors and analyzes real-time citizen activity streams, using Kafka, Redis Stack (Vector DB + Lua), AI anomaly detection, and FastAPI WebSockets.

---

## 🔬 System Overview & Architecture

Panopticon simulates and monitors target behaviors across Neo-London. It ingests multi-modal data streams, runs spatial-temporal & NLP threat analysis, executes threat-adaptive rate limiting, and streams everything to a live dashboard and interactive visualizer.

```mermaid
graph TD
    Sim[Citizen Simulator] -->|Produce Events| Kafka[Kafka Event Bus]
    Kafka -->|Consume Streams| Consumer[Stream Processor]
    Consumer -->|NLP / GPS Anomaly| AI[AI/ML Engine]
    AI -->|Threat Scores| Consumer
    Consumer -->|KNN Vector / Lua Limit| Redis[Redis Stack DB]
    Redis -->|Query Answers| Consumer
    Consumer -->|Push Coroutines| FastAPI[FastAPI Server]
    FastAPI -->|WebSocket Broadcast| Dash[Dashboard UI]
    FastAPI -->|Interactive Blueprint| Viz[Spatial Visualizer]
```

### 1. Core Components

*   **Citizen Simulator (`app/kafka_producer.py`):**
    Generates synthetic activities (CCTV facial scans, GPS coordinate checks, financial card swipes, and social posts) for tracked suspects (Harry Potter universe personas) at random intervals.
*   **Stream Ingestion Processor (`app/kafka_consumer.py`):**
    A multi-threaded Kafka consumer group that ingests event telemetry, coordinates data queries, updates suspect threat indexes, and executes actions.
*   **AI/ML Threat Engine (`app/ai_engine.py`):**
    *   *NLP Analyzer:* Flags subversive keywords in social media posts.
    *   *Spatial Analyzer:* Calculates travel speed between check-ins using the **Haversine formula** to detect impossible velocity anomalies.
*   **Redis Stack Database (`app/redis_client.py`):**
    *   *Vector Search (KNN):* Matches 128-dimensional facial embedding vectors using an **HNSW Cosine index** to identify citizens.
    *   *Adaptive Lua Rate Limiter:* Runs an atomic Lua script that dynamically limits suspect financial transactions based on their current threat index.
*   **FastAPI Control Room Server (`app/server.py`):**
    Asynchronously bridges background consumer threads with client connections, broadcasting logs, alerts, and metrics via WebSockets.

---

## 🎨 Visual Interfaces

### 🖥️ The Control Room Dashboard (`app/static/index.html`)
A dark-theme glassmorphic control room displaying suspect telemetry in real time:
*   Dynamic threat-level indices for each suspect.
*   Live surveillance console streaming decoded events.
*   Security threat level cards (CCTV match alerts, travel anomalies, financial blocks).
*   Manual anomaly overrides (Coordinated meetings, subversive broadcasts).

### 🔬 Spatial Architecture Visualizer (`app/static/visualizer.html`)
A mind-melting cyberpunk visualizer of the system's architecture, including:
*   **Matrix Code Rain Canvas:** Falling green alphanumeric streams displaying actual database commands (`FT.SEARCH`, `EVALSHA`, etc.).
*   **Live Telemetry HUD:** System performance metrics (heap size, Kafka lag, Redis ops/sec) represented via SVG sparklines.
*   **Monospace Tickers:** Per-node scrolling terminals showing real backend operations as they happen.
*   **Interactive Particle Streams:** Floating packet flows displaying detailed API routes and JSON payloads traveling along custom bezier paths.
*   **Cursor-Driven Parallax:** 3D parallax spatial depth for nodes and paths.

---

## 🚀 Quick Start Guide

### Prerequisites
*   [Python 3.9+](https://www.python.org/)
*   [Docker Desktop](https://www.docker.com/products/docker-desktop/)

### Step 1: Boot the Event Bus & Databases
Launch Kafka (ZooKeeper, Broker) and Redis Stack via Docker Compose:
```bash
docker-compose up -d
```

### Step 2: Set Up Virtual Environment & Dependencies
Navigate to the Python backend directory, configure the virtual environment, and install dependencies:
```bash
cd panopticon
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Step 3: Launch the Panopticon Server
Start the diagnostics pipeline and boot up the FastAPI control room:
```bash
python run.py
```
This runs the application on **`http://localhost:8002`**.

### Step 4: Explore
1. Open **`http://localhost:8002`** to view the **Surveillance Dashboard**.
2. Click **🔬 VIEW SYSTEM ARCHITECTURE VISUALIZER** in the footer (or go directly to `/visualizer`) to explore the spatial mapping engine.
