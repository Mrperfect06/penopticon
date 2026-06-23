# 👁️ PANOPTICON — Advanced System Design & Cyberpunk Engineering Spec
**Document Version:** `3.0.4-dev-override`  
**Classification:** `INTERNAL // MINISTRY OF INFORMATION SECURITY // LEVEL 5 ACCESS ONLY`

---

## 🛰️ 1. High-Throughput Event Topology & Ingestion Pipeline

The Panopticon ingestion pipeline is designed for low-latency serialization, queueing, and asynchronous event routing. It operates under a zero-loss event loop architecture.

```
[ Citizen Simulator (kafka_producer.py) ] 
                   │  
                   │ (1. Serialization: 128-dim Float32 arrays + coordinate struct)
                   ▼
       [ Confluent Kafka Broker ] 
         ├── Topic: `surveillance-cctv`   [Partition 0]
         ├── Topic: `surveillance-gps`    [Partition 0]
         ├── Topic: `surveillance-finance` [Partition 0]
         └── Topic: `surveillance-social`  [Partition 0]
                   │  
                   │ (2. Multi-threaded Ingestion Loop: Consumer Group Poll)
                   ▼
  [ Ingestion Router (kafka_consumer.py) ] 
         ├── CCTV Routing ──────► [ HNSW Cosine Index Vector Search ] ──► Redis Stack
         ├── GPS Routing ───────► [ Haversine Spatial Kinematic Check ] ─► AI Engine
         ├── Finance Routing ───► [ Atomic Lua Sliding Window Limiter ] ──► Redis Stack
         └── Social Routing ────► [ Monolithic RegEx NLP Classifier ] ───► AI Engine
                   │
                   │ (3. Coroutine Event Bridge: Thread-Safe Loop Dispatch)
                   ▼
  [ FastAPI Server (server.py) ] ────► Broadcast ──► [ WebSocket Client UI ]
```

### 1.1 Serialization Schema & Byte Alignment
Surveillance events are serialized to JSON. Biometric vectors are mapped as dense 128-dimensional array coordinates representing facial embedding dimensions.
*   **Payload Layout:** E.g., CCTV biometric scan format:
    ```json
    {
      "timestamp": 1719168000.000,
      "camera_id": "CCTV_CAM_847_NEOLONDON",
      "biometric_embedding": [0.0381, -0.1192, 0.7021, "...", -0.0042],
      "input_name_hint": "Harry Potter"
    }
    ```
    *Optimization Note:* On production clusters, this floats array is byte-aligned as a contiguous memory block (`np.float32` array of size `512` bytes) to minimize heap allocations during vector arithmetic.

### 1.2 Broker Failover Mechanism
In the event of physical Kafka cluster degradation or partition disconnects, the producer (`app/kafka_producer.py`) triggers a fallback handler:
$$\text{Fallback State} = \begin{cases} 
      \text{Kafka Broker} & \text{if } \text{status} = \text{connected} \\
      \text{Thread-Safe Lock Queue} & \text{if } \text{status} = \text{failed} 
   \end{cases}$$
The fallback queue handles in-memory message buffering without blocking producer operations.

---

## 🧠 2. Mathematical Kinematics & AI Threat Engine

The AI Threat Engine (`app/ai_engine.py`) evaluates real-time telemetry inputs using mathematical models.

### 2.1 Spherical Geolocation & Relativity Anomalies (Haversine Model)
To detect suspect teleportation or tracking evasion, coordinate pairs $(\text{lat}_1, \text{lon}_1)$ and $(\text{lat}_2, \text{lon}_2)$ are analyzed. The distance $d$ across the Earth's spheroid is computed via the **Haversine Formula**:

$$\Delta \varphi = \text{lat}_2 - \text{lat}_1$$
$$\Delta \lambda = \text{lon}_2 - \text{lon}_1$$
$$a = \sin^2\left(\frac{\Delta \varphi}{2}\right) + \cos(\text{lat}_1) \cdot \cos(\text{lat}_2) \cdot \sin^2\left(\frac{\Delta \lambda}{2}\right)$$
$$c = 2 \cdot \arctan2\left(\sqrt{a}, \sqrt{1 - a}\right)$$
$$\text{Distance } (d) = R \cdot c$$

*Where $R = 6371\text{ km}$ (Earth's volumetric radius).*

#### Speed Calculation & Threat Delta:
Once distance $d$ is determined, travel velocity $v$ is evaluated against time delta $\Delta t = t_2 - t_1$:

$$v = \frac{d}{\Delta t}$$

$$\text{Threat Delta } (\Delta T) = \begin{cases} 
      +30.0 & \text{if } v > 1000\text{ km/h} \quad \text{(Relativistic Anomaly)} \\
      +5.0  & \text{if } 200\text{ km/h} < v \le 1000\text{ km/h} \\
      0.0   & \text{if } v \le 200\text{ km/h}
   \end{cases}$$

---

## 💾 3. Vector Database & Atomic Sandbox Execution

Panopticon utilizes Redis Stack as a high-performance vector DB and execution environment.

### 3.1 Hierarchical Navigable Small World (HNSW) Vector Search
Biometric embeddings are queried against Redis Stack using a `VECTOR HNSW` index. The distance metric measures **Cosine Distance**, evaluating the directional similarity of high-dimensional vectors:

$$\text{Cosine Similarity} = \frac{\mathbf{A} \cdot \mathbf{B}}{\|\mathbf{A}\| \|\mathbf{B}\|} = \frac{\sum_{i=1}^{n} A_i B_i}{\sqrt{\sum_{i=1}^{n} A_i^2} \sqrt{\sum_{i=1}^{n} B_i^2}}$$
$$\text{Cosine Distance} = 1 - \text{Cosine Similarity}$$

#### Index Creation Command:
The index is built with high accuracy construction overrides:
```redis
FT.CREATE suspect_idx ON HASH 
  PREFIX 1 suspect: 
  SCHEMA 
    biometric_embedding VECTOR HNSW 6 
      TYPE FLOAT32 
      DIM 128 
      DISTANCE_METRIC COSINE 
      M 16 
      ef_construction 200 
      ef_runtime 50
```

---

### 3.2 Threat-Adaptive Lua Rate Limiter (Atomic Sliding Window)
To prevent race conditions, transaction limits are evaluated inside Redis using a custom Lua script executed in a single-threaded runtime sandbox.

#### How It Works:
Limits are scaled dynamically based on the suspect's current threat index:
$$\text{Transaction Limit} = \begin{cases} 
      \$0 & \text{if } T \ge 90 \quad \text{(LOCKDOWN)} \\
      \$100 & \text{if } 60 \le T < 90 \\
      \$2000 & \text{if } T < 60
   \end{cases}$$

#### Sandbox Lua Script:
```lua
local rate_limit_key = KEYS[1]       -- sliding window sorted set key
local suspect_key = KEYS[2]          -- hash key containing current threat score
local now = tonumber(ARGV[1])        -- current timestamp (ms)
local request_id = ARGV[2]           -- unique UUID for transaction
local window_size = tonumber(ARGV[3]) -- time window in seconds (e.g. 60)
local txn_amount = tonumber(ARGV[4])  -- transaction cost

-- 1. Extract current threat level
local threat_score = tonumber(redis.call("HGET", suspect_key, "threat_score") or "0")

-- 2. Determine threshold limit
local max_allowed = 2000.0
if threat_score >= 90.0 then
    max_allowed = 0.0
elseif threat_score >= 60.0 then
    max_allowed = 100.0
end

-- 3. Clear expired transactions outside the active window
local expiry_time = now - (window_size * 1000)
redis.call("ZREMRANGEBYSCORE", rate_limit_key, "-inf", expiry_time)

-- 4. Calculate total transaction volume in active window
local current_tx_ids = redis.call("ZRANGE", rate_limit_key, 0, -1, "WITHSCORES")
local window_sum = 0
for i = 1, #current_tx_ids, 2 do
    local tx_data = current_tx_ids[i]
    -- Splitting payload pattern: 'amount:uuid'
    local amt = tonumber(string.match(tx_data, "([^:]+):")) or 0
    window_sum = window_sum + amt
end

-- 5. Verdict Evaluation
if window_sum + txn_amount > max_allowed then
    -- Block transaction and increment target threat score
    local new_threat = math.min(100.0, threat_score + 18.0)
    redis.call("HSET", suspect_key, "threat_score", tostring(new_threat))
    return {0, tostring(new_threat), tostring(max_allowed), tostring(window_sum)}
else
    -- Authorize transaction and insert entry into sorted set
    local score_val = tostring(txn_amount) .. ":" .. request_id
    redis.call("ZADD", rate_limit_key, now, score_val)
    redis.call("EXPIRE", rate_limit_key, window_size)
    return {1, tostring(threat_score), tostring(max_allowed), tostring(window_sum + txn_amount)}
end
```

---

## 🔬 4. Cyberpunk Frontend Visualizer Engine & Math

The visualization layer (`app/static/visualizer.js`) maps logical architectures directly to GPU-accelerated coordinate layers.

### 4.1 Cubic Bezier Spline Pathing
Particles represent information packets traveling along connection pathways. The path curves are calculated on every tick using **Cubic Bezier Splines**:

$$\mathbf{P}(t) = (1-t)^3\mathbf{P}_0 + 3(1-t)^2t\mathbf{P}_{\text{cp1}} + 3(1-t)t^2\mathbf{P}_{\text{cp2}} + t^3\mathbf{P}_3$$

*Where:*
*   $\mathbf{P}_0$: Coordinates of the source node card.
*   $\mathbf{P}_3$: Coordinates of the destination node card.
*   $\mathbf{P}_{\text{cp1}}, \mathbf{P}_{\text{cp2}}$: Control points computed perpendicular to the path segment vector to prevent collisions.

```
       Control Point 1 (P_cp1)
             o - - - - .
            /            ` .
  Node     /                 ` .  Control Point 2 (P_cp2)
  Source  x                      o
  (P_0)    \                   /
             ` .             /
                 ` . - - - o Node Destination (P_3)
```

### 4.2 Matrix Rain Decay Calculations
The falling alphanumeric matrix stream utilizes a canvas double-buffered alpha decay algorithm to avoid CPU usage spikes:
1.  On each frame refresh, the canvas is filled with a low-opacity black sheet:
    $$\text{FillStyle} = \text{rgba}(4, 6, 12, 0.18)$$
2.  Characters are rendered monospaced at `10px` intervals.
3.  Character decay follows a linear transparency falloff:
    $$\alpha_{\text{frame } n} = \alpha_{\text{frame } n-1} - 0.02$$
This ensures the text streams naturally dissolve, preventing memory leaks in long-running displays.

### 4.3 Chromatic Aberration & CRT Shader Simulation
The retro CRT aesthetic uses a post-processing stylesheet overlay (`visualizer.css`):
*   **Chromatic Aberration:** Renders a color-channel displacement splitting RGB elements across screen coordinates:
    $$\text{displacement} = \text{linear-gradient}\left(90\text{deg}, \text{rgba}(255,0,0,k) \ 0\%, \ \text{transparent} \ 50\%, \ \text{rgba}(0,0,255,k) \ 100\%\right)$$
*   **CRT Scanline Animation:** A repeating linear gradient moving vertically at a steady rate:
    $$\text{gradient}(y) = \text{repeating-linear-gradient}(\text{to bottom}, \text{transparent } 0\text{px}, \text{transparent } 2\text{px}, \text{rgba}(0,0,0,0.12) \ 2\text{px}, \text{rgba}(0,0,0,0.12) \ 4\text{px})$$
    The system updates the vertical translation using hardware-accelerated animations (`transform: translateY(-4px)`) to ensure high frames-per-second performance.
