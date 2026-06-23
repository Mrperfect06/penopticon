// =========================================================================
//  PANOPTICON — Spatial Architecture Visualizer Engine
//  Particle System · Parallax · Interactive Node/Connection Details
// =========================================================================

(function () {
    "use strict";

    // ── Configuration ──────────────────────────────────────────────────

    const COLORS = {
        cyan:    { r: 0,   g: 229, b: 255 },
        magenta: { r: 224, g: 64,  b: 251 },
        orange:  { r: 255, g: 145, b: 0   },
        green:   { r: 0,   g: 230, b: 118 },
        yellow:  { r: 255, g: 234, b: 0   },
        red:     { r: 255, g: 23,  b: 68  },
    };

    // ── Component Nodes ────────────────────────────────────────────────

    const NODES = [
        {
            id: "simulator",
            icon: "🏙️",
            label: "Citizen Simulator",
            sublabel: "kafka_producer.py",
            color: "cyan",
            x: 12, y: 28,
            tags: ["Confluent Kafka", "Threading", "NumPy"],
            description: "Generates synthetic citizen activity events across Neo-London — CCTV facial scans, GPS telemetry, financial transactions, and social media posts. Produces to 4 Kafka topics at ~1.5s intervals.",
            details: [
                "5 tracked suspects (Harry Potter universe)",
                "2 unmonitored citizens for noise",
                "Biometric vectors (128-dim, cosine)",
                "Smooth position pathing with Haversine-safe offsets",
            ],
            detailBorder: "",
        },
        {
            id: "kafka",
            icon: "📡",
            label: "Kafka Stream Bus",
            sublabel: "4 Topics",
            color: "cyan",
            x: 40, y: 12,
            tags: ["Confluent Kafka", "Event Stream"],
            description: "High-throughput message broker distributing surveillance events across decoupled microservice consumers. Falls back to an in-memory mock queue when Kafka is unavailable.",
            details: [
                "surveillance-cctv (biometric vectors)",
                "surveillance-gps (coordinates)",
                "surveillance-finance (transactions)",
                "surveillance-social (text posts)",
            ],
            detailBorder: "",
        },
        {
            id: "processor",
            icon: "⚙️",
            label: "Stream Processor",
            sublabel: "kafka_consumer.py",
            color: "green",
            x: 52, y: 40,
            tags: ["Consumer Group", "Event Dispatch"],
            description: "Consumes all 4 surveillance topic streams. Dispatches events to the AI/ML Engine for analysis and Redis for storage, vector search, and rate limiting. Detects coordinated associations between suspects at the same location.",
            details: [
                "process_cctv() → Vector KNN match",
                "process_gps() → Haversine anomaly",
                "process_finance() → Lua rate limiter",
                "process_social() → NLP classification",
            ],
            detailBorder: "green-border",
        },
        {
            id: "ai_engine",
            icon: "🧠",
            label: "AI/ML Engine",
            sublabel: "ai_engine.py",
            color: "magenta",
            x: 22, y: 60,
            tags: ["NLP", "Haversine", "Anomaly"],
            description: "Stateless analysis module that classifies events for threat scoring. Runs keyword-based NLP on social posts, Haversine spatial-temporal anomaly detection on GPS movement, and financial purchase pattern analysis.",
            details: [
                "Subversive keyword detection (15 terms)",
                "Impossible travel: >1000 km/h threshold",
                "Suspicious merchant blacklist check",
                "Threat score diffs: -2.5 to +35.0",
            ],
            detailBorder: "magenta-border",
        },
        {
            id: "redis",
            icon: "🔴",
            label: "Redis Stack",
            sublabel: "redis_client.py",
            color: "red",
            x: 82, y: 60,
            tags: ["Vector DB", "Lua Scripts", "RediSearch"],
            description: "Multi-model database serving as the biometric vector index (HNSW cosine KNN), threat score hash store, association network graph, and atomic Lua-scripted dynamic rate limiter that adjusts limits based on live threat scores.",
            details: [
                "FT.SEARCH KNN on 128-dim FLOAT32 vectors",
                "Lua script: threat-adaptive rate limiting",
                "ZSET sliding window (60s / action type)",
                "Hash: suspect profiles + association JSON",
            ],
            detailBorder: "red-border",
        },
        {
            id: "fastapi",
            icon: "🚀",
            label: "FastAPI Server",
            sublabel: "server.py",
            color: "green",
            x: 36, y: 82,
            tags: ["REST API", "WebSocket", "Uvicorn"],
            description: "Asynchronous web server that coordinates all backend services. Exposes REST endpoints for manual anomaly triggers and rate-limit tests. Bridges Kafka consumer events to dashboard clients via real-time WebSocket broadcast.",
            details: [
                "GET /api/suspects → All profiles",
                "POST /api/anomaly → Trigger events",
                "POST /api/rate-limit-test → Lua test",
                "WS /api/ws → Live event stream",
            ],
            detailBorder: "green-border",
        },
        {
            id: "dashboard",
            icon: "🖥️",
            label: "Dashboard UI",
            sublabel: "index.html + app.js",
            color: "yellow",
            x: 64, y: 82,
            tags: ["WebSocket Client", "Vanilla JS"],
            description: "Real-time control room interface receiving live WebSocket event streams. Displays suspect profiles with dynamic threat meters, streaming console log, alert cards, and manual scenario override controls.",
            details: [
                "Live threat meter bars per suspect",
                "Streaming surveillance console",
                "Threat detection alert cards",
                "Manual anomaly trigger buttons",
            ],
            detailBorder: "yellow-border",
        },
    ];

    // ── Connection Definitions ─────────────────────────────────────────

    const CONNECTIONS = [
        {
            id: "sim-kafka",
            from: "simulator", to: "kafka",
            color: "cyan",
            label: "Event Production",
            description: "The Simulator produces JSON-serialized events into 4 Kafka topics. Each event contains a citizen key, timestamp, and type-specific payload (biometric vectors, coordinates, amounts, text).",
            payload: `{
  "topic": "surveillance-cctv",
  "key": "person_1",
  "value": {
    "timestamp": 1719168000.0,
    "camera_id": "CAM_847",
    "location": "Central Plaza",
    "biometric_embedding": [0.12, -0.04, ...],  // 128-dim
    "input_name_hint": "Harry Potter"
  }
}`,
        },
        {
            id: "kafka-proc",
            from: "kafka", to: "processor",
            color: "cyan",
            label: "Stream Consumption",
            description: "The Stream Processor subscribes to all 4 topics via a Kafka consumer group. Each message is deserialized and dispatched to the correct handler (CCTV, GPS, Finance, Social) based on its topic.",
            payload: `Consumer Group: panopticon-ingestion-group
Auto Offset Reset: latest
Topics: [surveillance-cctv, surveillance-gps,
         surveillance-finance, surveillance-social]`,
        },
        {
            id: "proc-ai",
            from: "processor", to: "ai_engine",
            color: "magenta",
            label: "Analysis Request",
            description: "The Processor sends event data to the AI Engine for classification. Social text goes through NLP keyword matching, GPS coordinates through Haversine anomaly detection, and financial data through merchant blacklist checks.",
            payload: `// Social Analysis
ai_engine.analyze_social_post(text)

// Movement Analysis  
ai_engine.analyze_movement(prev_loc, curr_loc)

// Financial Analysis
ai_engine.analyze_financial_anomaly(amount, merchant, location)`,
        },
        {
            id: "ai-proc",
            from: "ai_engine", to: "processor",
            color: "magenta",
            label: "Analysis Results",
            description: "The AI Engine returns classification results with threat score deltas. Subversive posts yield +15 to +35 threat diff, impossible travel yields +30, suspicious purchases yield +18.",
            payload: `{
  "is_subversive": true,
  "threat_diff": 20.0,
  "reason": "Subversive post (Keywords: hack, rebellion)",
  "score_confidence": 0.95
}`,
        },
        {
            id: "proc-redis",
            from: "processor", to: "redis",
            color: "orange",
            label: "DB Operations",
            description: "The Processor queries Redis for biometric vector search (KNN), updates threat scores in hash keys, records location history, manages association networks, and executes the Lua rate limiter script atomically.",
            payload: `// Vector KNN Search
FT.SEARCH suspect_idx "*=>[KNN 1 @biometric_embedding $vec]"

// Lua Rate Limiter (atomic)
EVALSHA <sha> 2 rate_limit:person_1:finance suspect:person_1
    <current_time> <request_id> <window_sec>`,
        },
        {
            id: "redis-proc",
            from: "redis", to: "processor",
            color: "orange",
            label: "Query Results",
            description: "Redis returns vector search matches (suspect ID, similarity score), rate limit verdicts (allowed/blocked, current count), and suspect profile data (threat score, status, associations).",
            payload: `// Vector Match
{ matched: true, id: "person_1", name: "Harry Potter",
  similarity: 0.97, threat_score: 42.5, status: "Suspect" }

// Rate Limit
{ allowed: false, threat_score: 85.0,
  max_requests: 0, current_count: 0 }  // LOCKDOWN`,
        },
        {
            id: "proc-fastapi",
            from: "processor", to: "fastapi",
            color: "green",
            label: "Processed Events",
            description: "After processing, the Consumer invokes the server callback function to push structured event payloads to all connected WebSocket clients. This bridges the background consumer thread to the async FastAPI event loop.",
            payload: `consumer_callback(event_type, data)
  → asyncio.run_coroutine_threadsafe(
      broadcast_to_websockets("cctv_match", {
        suspect_id, name, location,
        similarity, threat_score, status, log
      }), event_loop)`,
        },
        {
            id: "fastapi-dash",
            from: "fastapi", to: "dashboard",
            color: "green",
            label: "WebSocket Push",
            description: "The FastAPI server broadcasts processed events to all connected Dashboard WebSocket clients in real-time. Event types include: cctv_match, spatial_anomaly, transaction_processed, social_processed, association_alert.",
            payload: `WebSocket: ws://localhost:8000/api/ws

{ "type": "transaction_processed",
  "data": {
    "suspect_id": "person_4",
    "name": "Severus Snape",
    "amount": 1984.0,
    "allowed": false,
    "threat_score": 92.5,
    "status": "Critical",
    "rate_limit_info": "LOCKED (0/0)"
  }
}`,
        },
        {
            id: "dash-fastapi",
            from: "dashboard", to: "fastapi",
            color: "yellow",
            label: "User Commands",
            description: "The Dashboard sends REST API calls for manual scenario triggers (subversive broadcast, impossible travel, coordinated meeting, protest RSVP) and rate-limit stress tests via the override control panel.",
            payload: `POST /api/anomaly
{ "suspect_id": "person_5", "anomaly_type": "subversive_broadcast" }

POST /api/rate-limit-test
{ "suspect_id": "person_3", "merchant": "Banned Book Dealer", "amount": 99.99 }`,
        },
    ];

    // ── DOM References ─────────────────────────────────────────────────

    const scene = document.getElementById("scene");
    const canvas = document.getElementById("particle-canvas");
    const ctx = canvas.getContext("2d");
    const svgLayer = document.getElementById("connections-svg");
    const nodesLayer = document.getElementById("parallax-layer");
    const infoPanel = document.getElementById("info-panel");
    const connPanel = document.getElementById("connection-panel");
    const connPanelClose = document.getElementById("conn-panel-close");

    // ── State ──────────────────────────────────────────────────────────

    let W = window.innerWidth;
    let H = window.innerHeight;
    let mouseX = W / 2;
    let mouseY = H / 2;
    let particles = [];
    let nodePositions = {}; // Pixel positions of nodes
    let connectionPaths = []; // Computed bezier paths with SVG references
    let hoveredNode = null;
    let animFrameId = null;

    // ── New Systems State ──────────────────────────────────────────────

    const matrixCanvas = document.getElementById("matrix-canvas");
    const mCtx = matrixCanvas ? matrixCanvas.getContext("2d") : null;
    let matrixColumns = [];
    const charSet = "0123456789ABCDEFABCDEFGHIJKLMNOPQRSTUVWXYZ$+-*%=<>!&|?#@ァアィイゥウェエォオカガキギクグケゲコゴサザシジスズセゼソゾタダチヂッツヅテデトドナニヌネノハバパヒビピフブプヘベペホボポマミムメモヤャユュヨョラリルレロワヮヰヱヲンヴヵヶ";
    const codeFragments = ["FT.SEARCH", "EVALSHA", "KNN", "0x4B", "HNSW", "ZADD", "HSET", "POST", "GET", "SYN", "ACK", "UUID", "AES", "SHA256"];

    const METRICS = {
        events: { val: 847, history: Array(30).fill(847), domId: "m-events", sparkId: "spark-events" },
        heap: { val: 128.0, history: Array(30).fill(128.0), domId: "m-heap", sparkId: "spark-heap" },
        vecq: { val: 42, history: Array(30).fill(42), domId: "m-vecq", sparkId: "spark-vecq" },
        klag: { val: 3, history: Array(30).fill(3), domId: "m-klag", sparkId: "spark-klag" },
        rops: { val: 1247, history: Array(30).fill(1247), domId: "m-rops", sparkId: "spark-rops" },
        cpu: { val: 23, history: Array(30).fill(23), domId: "m-cpu", sparkId: "spark-cpu" }
    };

    const NODE_METRICS = {
        simulator: { label: "events/sec", val: 4.2, history: Array(20).fill(4.2), unit: "/s" },
        kafka: { label: "msg throughput", val: 847, history: Array(20).fill(847), unit: "/s" },
        processor: { label: "events processed", val: 412, history: Array(20).fill(412), unit: "/s" },
        ai_engine: { label: "inferences/sec", val: 38, history: Array(20).fill(38), unit: "/s" },
        redis: { label: "ops latency", val: 0.42, history: Array(20).fill(0.42), unit: "ms" },
        fastapi: { label: "req/sec", val: 127, history: Array(20).fill(127), unit: "/s" },
        dashboard: { label: "ws frames/sec", val: 24, history: Array(20).fill(24), unit: "/s" }
    };

    const TICKER_TEXTS = {
        simulator: "produce(topic='surveillance-cctv', key=person_1) · biometric_vec = np.random.randn(128) · time.sleep(1.5) · serialize_json(payload)",
        kafka: "TOPIC: surveillance-cctv | PARTITION: 0 | OFFSET: 48271 | KEY: person_3 | SIZE: 1.2KB | ACK: all",
        processor: "consumer.poll(1.0) → dispatch(CCTV) → process_cctv(msg) → ai_engine.analyze() → redis_client.update()",
        ai_engine: "classify_text(tokens) → is_subversive=True | haversine(lat1,lon1,lat2,lon2) → speed=1247km/h | threat_diff=+20.0",
        redis: "FT.SEARCH suspect_idx \"*=>[KNN 1 @biometric $vec]\" → person_1 (0.97) | EVALSHA <rate_limiter> 2 | ZADD | HSET",
        fastapi: "POST /api/anomaly 200 OK 12ms | WS broadcast → 3 clients | GET /api/suspects 200 OK 4ms | uvicorn.run()",
        dashboard: "ws.onmessage(cctv_match) → updateThreatMeter(person_1, 42.5) → appendConsoleLog() → renderAlertCard()"
    };

    const PACKET_LABELS = {
        "sim-kafka": [
            '{"suspect_id":"person_1","cam":"CAM_482"}',
            '{"suspect_id":"person_3","gps":"51.507,-0.127"}',
            '{"suspect_id":"person_2","post":"rebel movement..."}',
            '{"suspect_id":"person_5","amount":1500.00}'
        ],
        "kafka-proc": [
            "MSG[surveillance-cctv,offset:48291]",
            "MSG[surveillance-gps,offset:98471]",
            "MSG[surveillance-finance,offset:10294]",
            "MSG[surveillance-social,offset:44810]"
        ],
        "proc-ai": [
            'NLP.classify_post("rebel...")',
            'Geo.haversine("Plaza","Cross")',
            'Finance.check("Banned Books",1500)'
        ],
        "ai-proc": [
            '{"is_subversive":true,"threat":+25}',
            '{"impossible_travel":true,"speed":1240}',
            '{"blacklisted_merchant":true,"threat":+18}'
        ],
        "proc-redis": [
            'redis.FT.SEARCH("suspect_idx",KNN=1)',
            'redis.EVALSHA("rate_limiter_lua")',
            'redis.HSET("suspect:person_1")',
            'redis.ZADD("loc_history:person_3")'
        ],
        "redis-proc": [
            '{"matched":true,"sim":0.97}',
            '{"rate_limit":"BLOCKED","score":85}',
            '{"status":"OK","fields_updated":2}',
            '{"history_len":42}'
        ],
        "proc-fastapi": [
            "asyncio.run_coroutine(broadcast)",
            'FastAPI.broadcast("cctv_match")',
            'FastAPI.broadcast("anomaly")'
        ],
        "fastapi-dash": [
            'WS[{"type":"cctv_match","name":"Harry"}]',
            'WS[{"type":"alert","suspect":"Voldemort"}]',
            'WS[{"type":"blocked","amount":1500}]'
        ],
        "dash-fastapi": [
            "POST /api/anomaly {subversive}",
            "POST /api/rate-limit-test {1984}"
        ]
    };

    let pageStartTime = performance.now();
    let frameCount = 0;
    let fakePid = Math.floor(1000 + Math.random() * 9000);
    let labeledParticlesCount = 0;
    let hoveredConnId = null;
    let hexLabels = [];
    const hexChars = ["0x4B", "0xAF", "0xFF", "0x00", "0x7F", "0xC0", "ACK", "SYN", "ETX", "0x2A", "0x5C", "0x8E"];
    let lastBurstTime = 0;

    // ── Neural Data Mesh & Oscilloscope State ──────────────────────────
    let meshNodes = [];
    
    function initMeshNodes() {
        meshNodes = [];
        const count = 45;
        for (let i = 0; i < count; i++) {
            meshNodes.push({
                x: Math.random() * W,
                y: Math.random() * H,
                vx: (Math.random() - 0.5) * 0.4,
                vy: (Math.random() - 0.5) * 0.4
            });
        }
    }
    
    function drawDataMesh() {
        if (!mCtx) return;
        
        mCtx.fillStyle = "rgba(0, 229, 255, 0.18)";
        meshNodes.forEach((node) => {
            node.x += node.vx;
            node.y += node.vy;
            
            if (node.x < 0) node.x = W;
            if (node.x > W) node.x = 0;
            if (node.y < 0) node.y = H;
            if (node.y > H) node.y = 0;
            
            mCtx.beginPath();
            mCtx.arc(node.x, node.y, 1.2, 0, Math.PI * 2);
            mCtx.fill();
        });
        
        mCtx.lineWidth = 0.5;
        for (let i = 0; i < meshNodes.length; i++) {
            for (let j = i + 1; j < meshNodes.length; j++) {
                const dx = meshNodes[i].x - meshNodes[j].x;
                const dy = meshNodes[i].y - meshNodes[j].y;
                const dist = Math.sqrt(dx * dx + dy * dy);
                
                if (dist < 120) {
                    const alpha = (1 - dist / 120) * 0.09;
                    mCtx.strokeStyle = `rgba(0, 229, 255, ${alpha})`;
                    mCtx.beginPath();
                    mCtx.moveTo(meshNodes[i].x, meshNodes[i].y);
                    mCtx.lineTo(meshNodes[j].x, meshNodes[j].y);
                    mCtx.stroke();
                }
            }
        }
    }

    function drawOscilloscopeWaves() {
        if (!mCtx) return;
        const time = performance.now() * 0.0015;
        mCtx.lineWidth = 1;
        
        const waves = [
            { yBase: H * 0.85, amp: 18, freq: 0.003, speed: 1.5, color: "rgba(0, 229, 255, 0.05)" },
            { yBase: H * 0.86, amp: 12, freq: 0.005, speed: -1.0, color: "rgba(224, 64, 251, 0.04)" },
            { yBase: H * 0.84, amp: 22, freq: 0.002, speed: 0.8, color: "rgba(0, 230, 118, 0.03)" }
        ];
        
        waves.forEach(w => {
            mCtx.strokeStyle = w.color;
            mCtx.beginPath();
            for (let x = 0; x < W; x += 8) {
                const y = w.yBase + Math.sin(x * w.freq + time * w.speed) * w.amp * Math.cos(x * 0.001 - time * 0.5);
                if (x === 0) mCtx.moveTo(x, y);
                else mCtx.lineTo(x, y);
            }
            mCtx.stroke();
        });
    }

    // ── Initialize ─────────────────────────────────────────────────────

    function init() {
        resizeCanvas();
        computeNodePositions();
        renderNodes();
        renderConnections();
        initParticles();

        // System Clock Fake PID set
        const clockPidEl = document.getElementById("clock-pid");
        if (clockPidEl) clockPidEl.textContent = `PID ${fakePid}`;

        // Initial updates
        updateTelemetry();
        updateNodeMetrics();

        // Intervals for periodic updates
        setInterval(updateTelemetry, 500);
        setInterval(updateNodeMetrics, 800);

        attachEvents();
        tick();
    }

    // ── Canvas Resize ──────────────────────────────────────────────────

    function resizeCanvas() {
        const dpr = window.devicePixelRatio || 1;
        W = window.innerWidth;
        H = window.innerHeight;
        
        canvas.width = W * dpr;
        canvas.height = H * dpr;
        canvas.style.width = W + "px";
        canvas.style.height = H + "px";
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

        if (matrixCanvas && mCtx) {
            matrixCanvas.width = W * dpr;
            matrixCanvas.height = H * dpr;
            matrixCanvas.style.width = W + "px";
            matrixCanvas.style.height = H + "px";
            mCtx.setTransform(dpr, 0, 0, dpr, 0, 0);
            initMatrixRain();
        }
    }

    // ── Matrix Rain Engine ─────────────────────────────────────────────

    function initMatrixRain() {
        if (!matrixCanvas) return;
        const cols = Math.floor(W / 10) + 1;
        matrixColumns = [];
        for (let i = 0; i < cols; i++) {
            matrixColumns.push({
                x: i * 10,
                y: Math.random() * -H,
                speed: 1.2 + Math.random() * 2.8,
                chars: []
            });
        }
        initMeshNodes();
    }

    function drawMatrixRain() {
        if (!mCtx) return;
        mCtx.clearRect(0, 0, W, H);
        
        // Render layered background data mesh & signal waves
        drawDataMesh();
        drawOscilloscopeWaves();
        
        mCtx.font = "9px var(--font-mono)";
        
        matrixColumns.forEach((col) => {
            if (col.chars.length === 0 || col.y - col.chars[col.chars.length - 1].y > 14) {
                const charVal = Math.random() < 0.15 ? codeFragments[Math.floor(Math.random() * codeFragments.length)] : charSet[Math.floor(Math.random() * charSet.length)];
                col.chars.push({ y: col.y, char: charVal, opacity: 1 });
            }
            
            col.chars.forEach((c) => {
                mCtx.fillStyle = `rgba(0, 230, 118, ${c.opacity * 0.42})`;
                mCtx.fillText(c.char, col.x, c.y);
                c.opacity -= 0.02;
            });
            
            col.chars = col.chars.filter(c => c.opacity > 0 && c.y < H);
            
            col.y += col.speed;
            if (col.y > H + 100) {
                col.y = -20;
                col.speed = 1.2 + Math.random() * 2.8;
            }
        });
    }

    // ── Compute Node Pixel Positions ───────────────────────────────────

    function computeNodePositions() {
        NODES.forEach((n) => {
            nodePositions[n.id] = {
                x: (n.x / 100) * W,
                y: (n.y / 100) * H,
            };
        });
    }

    // ── Render Node Cards ──────────────────────────────────────────────

    function renderNodes() {
        nodesLayer.innerHTML = "";
        NODES.forEach((n) => {
            const card = document.createElement("div");
            card.className = "node-card";
            card.dataset.nodeId = n.id;
            card.dataset.color = n.color;
            card.style.left = n.x + "%";
            card.style.top = n.y + "%";

            const tagsHtml = n.tags
                .map((t) => `<span class="tech-tag">${t}</span>`)
                .join("");

            const colorVal = COLORS[n.color] || COLORS.cyan;
            const colorStr = `rgb(${colorVal.r}, ${colorVal.g}, ${colorVal.b})`;
            const colorFillStr = `rgba(${colorVal.r}, ${colorVal.g}, ${colorVal.b}, 0.08)`;
            
            const codeTxt = TICKER_TEXTS[n.id] || "";
            const doubleTxt = `${codeTxt} &nbsp;&nbsp;&nbsp;&nbsp; · &nbsp;&nbsp;&nbsp;&nbsp; ${codeTxt}`;
            const duration = Math.max(15, codeTxt.length * 0.25) + "s";

            card.innerHTML = `
                <div class="node-halo"></div>
                <div class="node-holo-ring"></div>
                <div class="node-icon-row">
                    <span class="node-icon">${n.icon}</span>
                    <span class="node-label">${n.label}</span>
                    <span class="node-status-dot"></span>
                </div>
                <span class="node-sublabel">${n.sublabel}</span>
                <div class="node-tech-tags">${tagsHtml}</div>
                
                <div class="node-metric-row">
                    <span class="node-metric-label">${NODE_METRICS[n.id].label}</span>
                    <span class="node-metric-val">0.00</span>
                </div>
                <div class="node-sparkline">
                    <svg viewBox="0 0 140 22" preserveAspectRatio="none" style="width:100%; height:100%; display:block;">
                        <polygon points="0,22 140,22" fill="${colorFillStr}"></polygon>
                        <polyline points="0,22 140,22" stroke="${colorStr}" stroke-width="1" fill="none"></polyline>
                    </svg>
                </div>
                <div class="code-ticker">
                    <div class="ticker-track" style="animation-duration: ${duration};">
                        <span class="ticker-char">${doubleTxt}</span>
                    </div>
                </div>
            `;

            nodesLayer.appendChild(card);
        });
    }

    // ── Render SVG Connection Paths ────────────────────────────────────

    function renderConnections() {
        // Remove old paths (keep <defs>)
        svgLayer.querySelectorAll(".connection-group").forEach((g) => g.remove());
        connectionPaths = [];

        CONNECTIONS.forEach((conn, idx) => {
            const fromPos = nodePositions[conn.from];
            const toPos = nodePositions[conn.to];
            if (!fromPos || !toPos) return;

            // Compute control points for a smooth cubic bezier
            const cp = computeControlPoints(fromPos, toPos, conn.id);
            const pathD = `M ${fromPos.x} ${fromPos.y} C ${cp.cp1x} ${cp.cp1y}, ${cp.cp2x} ${cp.cp2y}, ${toPos.x} ${toPos.y}`;

            // Create SVG group
            const g = document.createElementNS("http://www.w3.org/2000/svg", "g");
            g.classList.add("connection-group");

            // Hit area (wider, invisible, for click)
            const hitPath = document.createElementNS("http://www.w3.org/2000/svg", "path");
            hitPath.setAttribute("d", pathD);
            hitPath.classList.add("connection-hit-area");
            hitPath.dataset.connId = conn.id;

            // Visible path
            const visPath = document.createElementNS("http://www.w3.org/2000/svg", "path");
            visPath.setAttribute("d", pathD);
            visPath.classList.add("connection-path", conn.color);
            visPath.setAttribute("stroke", `url(#grad-${conn.color})`);
            visPath.setAttribute("marker-end", `url(#arrow-${conn.color})`);
            visPath.style.animationDelay = (0.5 + idx * 0.15) + "s";

            // Compute path length for stroke-dasharray animation
            g.appendChild(hitPath);
            g.appendChild(visPath);
            svgLayer.appendChild(g);

            const totalLen = visPath.getTotalLength();
            visPath.style.strokeDasharray = totalLen;
            visPath.style.strokeDashoffset = totalLen;

            connectionPaths.push({
                id: conn.id,
                from: fromPos,
                to: toPos,
                cp,
                color: conn.color,
                svgPath: visPath,
                totalLen,
            });
        });
    }

    function computeControlPoints(from, to, connId) {
        const dx = to.x - from.x;
        const dy = to.y - from.y;
        const dist = Math.sqrt(dx * dx + dy * dy);
        const curvature = Math.min(dist * 0.35, 180);

        // Default: curve outward perpendicular
        const midX = (from.x + to.x) / 2;
        const midY = (from.y + to.y) / 2;
        const normX = -dy / dist;
        const normY = dx / dist;

        // Determine offset direction based on connection to avoid overlap
        let offsetDir = 1;
        // Return paths curve the other way
        if (connId === "ai-proc" || connId === "redis-proc" || connId === "dash-fastapi") {
            offsetDir = -1;
        }

        const offset = curvature * 0.3 * offsetDir;

        return {
            cp1x: midX + normX * offset - dx * 0.15,
            cp1y: midY + normY * offset - dy * 0.15,
            cp2x: midX + normX * offset + dx * 0.15,
            cp2y: midY + normY * offset + dy * 0.15,
        };
    }

    // ── Particle System ────────────────────────────────────────────────

    const PARTICLE_CONFIG = {
        spawnInterval: 120, // ms between spawns per connection
        speed: 0.004,       // progress per frame (0..1)
        size: 2.5,
        trailLength: 6,
        glowRadius: 8,
    };

    let lastSpawnTime = {};

    function initParticles() {
        CONNECTIONS.forEach((conn) => {
            lastSpawnTime[conn.id] = 0;
        });
    }

    function spawnParticle(conn) {
        const cp = connectionPaths.find((c) => c.id === conn.id);
        if (!cp) return;

        const col = COLORS[conn.color] || COLORS.cyan;
        
        // Check if we should spawn with DOM label
        let labelSpan = null;
        const labelList = PACKET_LABELS[conn.id];
        if (labelList && Math.random() < 0.35 && labeledParticlesCount < 25) {
            const text = labelList[Math.floor(Math.random() * labelList.length)];
            labelSpan = document.createElement("span");
            labelSpan.className = "packet-label";
            labelSpan.textContent = text;
            const streamContainer = document.getElementById("hex-stream-container");
            if (streamContainer) {
                streamContainer.appendChild(labelSpan);
                setTimeout(() => labelSpan.classList.add("visible"), 10);
                labeledParticlesCount++;
            }
        }

        particles.push({
            connId: conn.id,
            from: cp.from,
            to: cp.to,
            cp: cp.cp,
            t: 0,
            speed: PARTICLE_CONFIG.speed * (0.8 + Math.random() * 0.4),
            color: col,
            size: PARTICLE_CONFIG.size * (0.7 + Math.random() * 0.6),
            trail: [],
            opacity: 1,
            labelEl: labelSpan
        });
    }

    function checkBursts() {
        const now = performance.now();
        if (now - lastBurstTime > 3000) {
            lastBurstTime = now;
            const conn = CONNECTIONS[Math.floor(Math.random() * CONNECTIONS.length)];
            triggerBurst(conn);
        }
    }

    function triggerBurst(conn) {
        const cp = connectionPaths.find((c) => c.id === conn.id);
        if (!cp) return;

        // Brighten connection path
        if (cp.svgPath) {
            cp.svgPath.style.strokeWidth = "3.5px";
            cp.svgPath.style.opacity = "1";
            setTimeout(() => {
                cp.svgPath.style.strokeWidth = "";
                cp.svgPath.style.opacity = "";
            }, 800);
        }

        const count = 8 + Math.floor(Math.random() * 5); // 8-12 particles
        for (let i = 0; i < count; i++) {
            const col = COLORS[conn.color] || COLORS.cyan;
            const isSquare = Math.random() < 0.20;
            particles.push({
                connId: conn.id,
                from: cp.from,
                to: cp.to,
                cp: cp.cp,
                t: -i * 0.025, // staggered spawn
                speed: PARTICLE_CONFIG.speed * (0.8 + Math.random() * 0.4),
                color: col,
                size: PARTICLE_CONFIG.size * (0.6 + Math.random() * 0.8),
                isSquare,
                trail: [],
                opacity: 1,
                labelEl: null
            });
        }
    }

    function updateParticles() {
        const now = performance.now();

        // Check for periodic bursts
        checkBursts();

        // Spawn new particles
        CONNECTIONS.forEach((conn) => {
            if (now - (lastSpawnTime[conn.id] || 0) > PARTICLE_CONFIG.spawnInterval * (0.7 + Math.random() * 0.6)) {
                spawnParticle(conn);
                lastSpawnTime[conn.id] = now;
            }
        });

        // Update existing particles
        for (let i = particles.length - 1; i >= 0; i--) {
            const p = particles[i];
            p.t += p.speed;

            if (p.t < 0) continue; // Waiting for stagger (burst)

            if (p.t >= 1) {
                p.opacity -= 0.15;
                if (p.opacity <= 0) {
                    if (p.labelEl) {
                        p.labelEl.remove();
                        labeledParticlesCount--;
                    }
                    particles.splice(i, 1);
                    continue;
                }
            }

            // Calculate position along bezier
            const pos = cubicBezier(p.from, p.cp, p.to, Math.min(p.t, 1));

            // Store trail
            p.trail.push({ x: pos.x, y: pos.y });
            if (p.trail.length > PARTICLE_CONFIG.trailLength) {
                p.trail.shift();
            }

            p.currentX = pos.x;
            p.currentY = pos.y;

            // Position packet labels
            if (p.labelEl) {
                p.labelEl.style.left = `${pos.x}px`;
                p.labelEl.style.top = `${pos.y - 12}px`;
            }
        }
    }

    function drawParticles() {
        // Clear canvas
        ctx.clearRect(0, 0, W, H);

        particles.forEach((p) => {
            if (!p.currentX || p.t < 0) return;

            const { r, g, b } = p.color;

            // Draw trail
            if (p.trail.length > 1) {
                for (let i = 1; i < p.trail.length; i++) {
                    const alpha = (i / p.trail.length) * 0.3 * p.opacity;
                    const trailSize = p.size * (i / p.trail.length) * 0.6;
                    ctx.beginPath();
                    ctx.arc(p.trail[i].x, p.trail[i].y, trailSize, 0, Math.PI * 2);
                    ctx.fillStyle = `rgba(${r}, ${g}, ${b}, ${alpha})`;
                    ctx.fill();
                }
            }

            // Draw glow
            const glowGrad = ctx.createRadialGradient(
                p.currentX, p.currentY, 0,
                p.currentX, p.currentY, PARTICLE_CONFIG.glowRadius
            );
            glowGrad.addColorStop(0, `rgba(${r}, ${g}, ${b}, ${0.25 * p.opacity})`);
            glowGrad.addColorStop(1, `rgba(${r}, ${g}, ${b}, 0)`);
            ctx.beginPath();
            ctx.arc(p.currentX, p.currentY, PARTICLE_CONFIG.glowRadius, 0, Math.PI * 2);
            ctx.fillStyle = glowGrad;
            ctx.fill();

            // Draw particle core
            if (p.isSquare) {
                ctx.fillStyle = `rgba(${r}, ${g}, ${b}, ${0.9 * p.opacity})`;
                ctx.fillRect(p.currentX - p.size, p.currentY - p.size, p.size * 2, p.size * 2);
            } else {
                ctx.beginPath();
                ctx.arc(p.currentX, p.currentY, p.size, 0, Math.PI * 2);
                ctx.fillStyle = `rgba(${r}, ${g}, ${b}, ${0.9 * p.opacity})`;
                ctx.fill();
            }
        });
    }

    // Cubic bezier helper
    function cubicBezier(from, cp, to, t) {
        const mt = 1 - t;
        const mt2 = mt * mt;
        const t2 = t * t;

        return {
            x: mt2 * mt * from.x + 3 * mt2 * t * cp.cp1x + 3 * mt * t2 * cp.cp2x + t2 * t * to.x,
            y: mt2 * mt * from.y + 3 * mt2 * t * cp.cp1y + 3 * mt * t2 * cp.cp2y + t2 * t * to.y,
        };
    }

    // ── Mouse Parallax ─────────────────────────────────────────────────

    const PARALLAX_STRENGTH = 12;

    function updateParallax() {
        const nx = (mouseX / W - 0.5) * 2; // -1..1
        const ny = (mouseY / H - 0.5) * 2;

        const tx = -nx * PARALLAX_STRENGTH;
        const ty = -ny * PARALLAX_STRENGTH;

        nodesLayer.style.transform = `translate3d(${tx}px, ${ty}px, 0)`;
    }

    // ── Telemetry Simulator ────────────────────────────────────────────

    function updateTelemetry() {
        // events/sec
        const eventsDelta = Math.floor((Math.random() - 0.5) * 150);
        METRICS.events.val = Math.max(200, METRICS.events.val + eventsDelta);
        if (Math.random() < 0.05) {
            METRICS.events.val = 1200 + Math.floor(Math.random() * 300);
            triggerTelemetryStatusFlash();
        }
        document.getElementById(METRICS.events.domId).textContent = Math.round(METRICS.events.val);
        METRICS.events.history.push(METRICS.events.val);
        if (METRICS.events.history.length > 30) METRICS.events.history.shift();
        drawSparkline("events");

        // heap alloc
        const heapDelta = (Math.random() - 0.5) * 3;
        METRICS.heap.val = Math.max(100, Math.min(160, METRICS.heap.val + heapDelta));
        document.getElementById(METRICS.heap.domId).textContent = METRICS.heap.val.toFixed(1) + " MB";
        METRICS.heap.history.push(METRICS.heap.val);
        if (METRICS.heap.history.length > 30) METRICS.heap.history.shift();
        drawSparkline("heap");

        // vec queries
        const vecqDelta = Math.floor((Math.random() - 0.5) * 8);
        METRICS.vecq.val = Math.max(10, Math.min(80, METRICS.vecq.val + vecqDelta));
        document.getElementById(METRICS.vecq.domId).textContent = Math.round(METRICS.vecq.val) + "/s";
        METRICS.vecq.history.push(METRICS.vecq.val);
        if (METRICS.vecq.history.length > 30) METRICS.vecq.history.shift();
        drawSparkline("vecq");

        // kafka lag
        const klagDelta = Math.random() > 0.6 ? 1 : (Math.random() < 0.45 ? -1 : 0);
        METRICS.klag.val = Math.max(0, Math.min(15, METRICS.klag.val + klagDelta));
        document.getElementById(METRICS.klag.domId).textContent = Math.round(METRICS.klag.val);
        METRICS.klag.history.push(METRICS.klag.val);
        if (METRICS.klag.history.length > 30) METRICS.klag.history.shift();
        drawSparkline("klag");

        // redis ops
        const ropsDelta = Math.floor((Math.random() - 0.5) * 200);
        METRICS.rops.val = Math.max(600, Math.min(2200, METRICS.rops.val + ropsDelta));
        document.getElementById(METRICS.rops.domId).textContent = METRICS.rops.val.toLocaleString();
        METRICS.rops.history.push(METRICS.rops.val);
        if (METRICS.rops.history.length > 30) METRICS.rops.history.shift();
        drawSparkline("rops");

        // cpu load
        const cpuDelta = Math.floor((Math.random() - 0.5) * 6);
        METRICS.cpu.val = Math.max(12, Math.min(45, METRICS.cpu.val + cpuDelta));
        document.getElementById(METRICS.cpu.domId).textContent = Math.round(METRICS.cpu.val) + "%";
        METRICS.cpu.history.push(METRICS.cpu.val);
        if (METRICS.cpu.history.length > 30) METRICS.cpu.history.shift();
        drawSparkline("cpu");
    }

    function triggerTelemetryStatusFlash() {
        const statusEl = document.getElementById("hud-status");
        if (statusEl) {
            statusEl.textContent = "⚠ ELEVATED";
            statusEl.style.color = "var(--yellow)";
            statusEl.style.textShadow = "0 0 10px rgba(255, 234, 0, 0.6)";
            
            statusEl.style.animation = "none";
            // force reflow
            statusEl.offsetHeight;
            statusEl.style.animation = "hud-status-glow 2.5s ease-in-out infinite, metric-pulse 0.3s ease-in-out";
            
            setTimeout(() => {
                statusEl.textContent = "● NOMINAL";
                statusEl.style.color = "var(--green)";
                statusEl.style.textShadow = "0 0 10px rgba(0, 230, 118, 0.4)";
                statusEl.style.animation = "hud-status-glow 2.5s ease-in-out infinite";
            }, 1500);
        }
    }

    // ── Sparkline Renderer ─────────────────────────────────────────────

    function drawSparkline(metricKey) {
        const m = METRICS[metricKey];
        const svg = document.getElementById(m.sparkId);
        if (!svg) return;
        
        const hist = m.history;
        const min = Math.min(...hist);
        const max = Math.max(...hist);
        const range = max - min || 1;
        
        const pts = hist.map((val, idx) => {
            const x = (idx / (hist.length - 1)) * 60;
            const y = 20 - ((val - min) / range) * 16 - 2;
            return `${x.toFixed(1)},${y.toFixed(1)}`;
        });
        
        const polylinePts = pts.join(" ");
        const polygonPts = `0,20 ${polylinePts} 60,20`;
        
        let polyline = svg.querySelector("polyline");
        if (!polyline) {
            polyline = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
            polyline.setAttribute("stroke", metricKey === "cpu" ? "var(--red)" : "var(--cyan)");
            polyline.setAttribute("stroke-width", "1.5");
            polyline.setAttribute("fill", "none");
            svg.appendChild(polyline);
        }
        polyline.setAttribute("points", polylinePts);
        
        let polygon = svg.querySelector("polygon");
        if (!polygon) {
            polygon = document.createElementNS("http://www.w3.org/2000/svg", "polygon");
            polygon.setAttribute("fill", metricKey === "cpu" ? "rgba(255, 23, 68, 0.08)" : "rgba(0, 229, 255, 0.08)");
            svg.appendChild(polygon);
        }
        polygon.setAttribute("points", polygonPts);
    }

    // ── Per-Node Sparklines & Metrics ──────────────────────────────────

    function updateNodeMetrics() {
        Object.keys(NODE_METRICS).forEach((nodeId) => {
            const nm = NODE_METRICS[nodeId];
            const change = (Math.random() - 0.5) * (nm.val * 0.15);
            nm.val = Math.max(0.01, nm.val + change);
            
            nm.history.push(nm.val);
            if (nm.history.length > 20) nm.history.shift();
            
            const card = document.querySelector(`.node-card[data-node-id="${nodeId}"]`);
            if (card) {
                const valEl = card.querySelector(".node-metric-val");
                if (valEl) {
                    const formattedVal = nm.val >= 100 ? Math.round(nm.val) : nm.val.toFixed(2);
                    valEl.textContent = `${formattedVal}${nm.unit}`;
                }
                
                const polyline = card.querySelector(".node-sparkline polyline");
                const polygon = card.querySelector(".node-sparkline polygon");
                if (polyline && polygon) {
                    const hist = nm.history;
                    const min = Math.min(...hist);
                    const max = Math.max(...hist);
                    const range = max - min || 1;
                    
                    const pts = hist.map((val, idx) => {
                        const x = (idx / (hist.length - 1)) * 140;
                        const y = 20 - ((val - min) / range) * 16 - 2;
                        return `${x.toFixed(1)},${y.toFixed(1)}`;
                    });
                    const polylinePts = pts.join(" ");
                    polyline.setAttribute("points", polylinePts);
                    polygon.setAttribute("points", `0,22 ${polylinePts} 140,22`);
                }
            }
        });
    }

    // ── Floating Connection Hex Stream Labels ─────────────────────────

    function spawnHexLabelsForConnection(connId) {
        clearHexLabels();
        const cp = connectionPaths.find((c) => c.id === connId);
        if (!cp) return;
        
        const container = document.getElementById("hex-stream-container");
        if (!container) return;
        
        const count = 6;
        for (let i = 0; i < count; i++) {
            const labelSpan = document.createElement("span");
            labelSpan.className = "hex-label";
            labelSpan.classList.add(cp.color);
            labelSpan.textContent = hexChars[Math.floor(Math.random() * hexChars.length)];
            container.appendChild(labelSpan);
            
            hexLabels.push({
                el: labelSpan,
                cp,
                t: i / count,
                speed: 0.0015 + Math.random() * 0.0015
            });
        }
    }
    
    function clearHexLabels() {
        hexLabels.forEach(hl => hl.el.remove());
        hexLabels = [];
    }
    
    function updateHexLabels() {
        hexLabels.forEach((hl) => {
            hl.t += hl.speed;
            if (hl.t > 1) {
                hl.t = 0;
                hl.el.textContent = hexChars[Math.floor(Math.random() * hexChars.length)];
            }
            const pos = cubicBezier(hl.cp.from, hl.cp.cp, hl.cp.to, hl.t);
            hl.el.style.left = `${pos.x}px`;
            hl.el.style.top = `${pos.y - 8}px`;
        });
    }

    // ── System Clock ───────────────────────────────────────────────────

    function updateSystemClock() {
        frameCount++;
        
        const now = new Date();
        const h = String(now.getHours()).padStart(2, '0');
        const m = String(now.getMinutes()).padStart(2, '0');
        const s = String(now.getSeconds()).padStart(2, '0');
        const ms = String(now.getMilliseconds()).padStart(3, '0');
        
        const clockValEl = document.getElementById("clock-value");
        if (clockValEl) clockValEl.textContent = `${h}:${m}:${s}.${ms}`;
        
        const clockFrameEl = document.getElementById("clock-frame");
        if (clockFrameEl) clockFrameEl.textContent = String(frameCount).padStart(6, '0');
        
        const elapsedSec = Math.floor((performance.now() - pageStartTime) / 1000);
        const uh = String(Math.floor(elapsedSec / 3600)).padStart(2, '0');
        const um = String(Math.floor((elapsedSec % 3600) / 60)).padStart(2, '0');
        const us = String(elapsedSec % 60).padStart(2, '0');
        
        const clockUptimeEl = document.getElementById("clock-uptime");
        if (clockUptimeEl) clockUptimeEl.textContent = `+${uh}h ${um}m ${us}s`;
    }

    // ── Info Panel (node hover) ────────────────────────────────────────

    function showInfoPanel(nodeId, mouseEvt) {
        const node = NODES.find((n) => n.id === nodeId);
        if (!node) return;

        const detailsHtml = node.details
            .map((d) => `<li class="${node.detailBorder}">${d}</li>`)
            .join("");

        infoPanel.innerHTML = `
            <div class="info-panel-title">${node.icon} ${node.label}</div>
            <div class="info-panel-subtitle">${node.sublabel}</div>
            <p class="info-panel-desc">${node.description}</p>
            <div class="info-section-title">Key Operations</div>
            <ul class="info-data-list">${detailsHtml}</ul>
        `;

        // Position near mouse but clamp to viewport
        let px = mouseEvt.clientX + 20;
        let py = mouseEvt.clientY - 20;

        if (px + 340 > W) px = mouseEvt.clientX - 340;
        if (py + 350 > H) py = H - 360;
        if (py < 10) py = 10;

        infoPanel.style.left = px + "px";
        infoPanel.style.top = py + "px";
        infoPanel.classList.add("visible");
    }

    function hideInfoPanel() {
        infoPanel.classList.remove("visible");
    }

    // ── Connection Panel (path click) ──────────────────────────────────

    function showConnectionPanel(connId) {
        const conn = CONNECTIONS.find((c) => c.id === connId);
        if (!conn) return;

        const fromNode = NODES.find((n) => n.id === conn.from);
        const toNode = NODES.find((n) => n.id === conn.to);

        document.getElementById("conn-panel-title").textContent = conn.label.toUpperCase();
        document.getElementById("conn-panel-flow").innerHTML = `
            <span class="flow-endpoint">${fromNode.icon} ${fromNode.label}</span>
            <span class="flow-arrow">→</span>
            <span class="flow-endpoint">${toNode.icon} ${toNode.label}</span>
        `;
        document.getElementById("conn-panel-desc").textContent = conn.description;
        document.getElementById("conn-panel-payload").textContent = conn.payload;

        connPanel.classList.add("visible");
    }

    function hideConnectionPanel() {
        connPanel.classList.remove("visible");
    }

    // ── Event Listeners ────────────────────────────────────────────────

    function attachEvents() {
        // Mouse move for parallax + info panel tracking
        window.addEventListener("mousemove", (e) => {
            mouseX = e.clientX;
            mouseY = e.clientY;

            if (hoveredNode) {
                showInfoPanel(hoveredNode, e);
            }
        });

        // Node hover
        nodesLayer.addEventListener("mouseover", (e) => {
            const card = e.target.closest(".node-card");
            if (card) {
                hoveredNode = card.dataset.nodeId;
                showInfoPanel(hoveredNode, e);
            }
        });

        nodesLayer.addEventListener("mouseout", (e) => {
            const card = e.target.closest(".node-card");
            if (card) {
                hoveredNode = null;
                hideInfoPanel();
            }
        });

        // Connection click
        svgLayer.addEventListener("click", (e) => {
            const hitArea = e.target.closest(".connection-hit-area");
            if (hitArea) {
                showConnectionPanel(hitArea.dataset.connId);
            }
        });

        // Connection Hover for Hex Stream Labels
        svgLayer.addEventListener("mouseover", (e) => {
            const hitArea = e.target.closest(".connection-hit-area");
            if (hitArea) {
                const connId = hitArea.dataset.connId;
                if (hoveredConnId !== connId) {
                    hoveredConnId = connId;
                    spawnHexLabelsForConnection(connId);
                }
            }
        });

        svgLayer.addEventListener("mouseout", (e) => {
            const hitArea = e.target.closest(".connection-hit-area");
            if (hitArea) {
                const related = e.relatedTarget;
                if (!related || !related.closest(".connection-hit-area")) {
                    hoveredConnId = null;
                    clearHexLabels();
                }
            }
        });

        // Close connection panel
        connPanelClose.addEventListener("click", hideConnectionPanel);

        // Click outside panels to close
        scene.addEventListener("click", (e) => {
            if (!e.target.closest(".connection-panel") && !e.target.closest(".connection-hit-area")) {
                hideConnectionPanel();
            }
        });

        // Window resize
        window.addEventListener("resize", () => {
            resizeCanvas();
            computeNodePositions();
            renderConnections();
            
            // Re-init particles for new positions
            particles = [];
            
            // Clean up any remaining packet labels/hex labels
            const container = document.getElementById("hex-stream-container");
            if (container) container.innerHTML = "";
            labeledParticlesCount = 0;
            hexLabels = [];
        });
    }

    // ── Animation Loop ─────────────────────────────────────────────────

    function tick() {
        updateParallax();
        updateParticles();
        drawParticles();
        drawMatrixRain();
        updateHexLabels();
        updateSystemClock();
        animFrameId = requestAnimationFrame(tick);
    }

    // ── Launch ─────────────────────────────────────────────────────────

    window.addEventListener("DOMContentLoaded", init);
})();
