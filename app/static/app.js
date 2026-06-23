// --- State Management ---
let suspects = [];
let socket = null;
let alertsCount = 0;

// Dom Mapping
const suspectsGrid = document.getElementById("suspects-grid");
const consoleLogs = document.getElementById("console-logs");
const alertsContainer = document.getElementById("alerts-container");
const alertsCountBadge = document.getElementById("alerts-count-badge");
const clearConsoleBtn = document.getElementById("clear-console-btn");
const kafkaStatusDot = document.getElementById("kafka-status-dot");
const kafkaStatusText = document.getElementById("kafka-status-text");
const wsStatusDot = document.getElementById("ws-status-dot");
const wsStatusText = document.getElementById("ws-status-text");

// Initialize WebSockets Connection
function connectWebSocket() {
    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${protocol}//${window.location.host}/api/ws`;
    
    setWsStatus("connecting", "CONNECTING...");
    socket = new WebSocket(wsUrl);

    socket.onopen = () => {
        setWsStatus("connected", "ONLINE");
        addConsoleLine("[SYSTEM] WebSocket telemetry link established.", "system-line");
    };

    socket.onmessage = (event) => {
        const payload = JSON.parse(event.data);
        handleStreamMessage(payload.type, payload.data);
    };

    socket.onclose = () => {
        setWsStatus("disconnected", "OFFLINE");
        addConsoleLine("[SYSTEM] Alert: WebSocket disconnected. Attempting reconnect in 3s...", "alert-line");
        setTimeout(connectWebSocket, 3000);
    };

    socket.onerror = (err) => {
        console.error("WebSocket Error:", err);
        socket.close();
    };
}

// Set websocket indicators
function setWsStatus(status, text) {
    wsStatusText.textContent = text;
    wsStatusDot.className = "status-dot";
    
    if (status === "connected") {
        wsStatusDot.classList.add("pulsing-green");
    } else if (status === "connecting") {
        wsStatusDot.classList.add("pulsing-orange");
    } else {
        wsStatusDot.classList.add("pulsing-red");
    }
}

// Handle incoming message types
function handleStreamMessage(type, data) {
    switch (type) {
        case "init_state":
            suspects = data.suspects;
            updateKafkaStatus(data.kafka_active);
            renderSuspects();
            break;
            
        case "cctv_match":
            updateSuspectState(data.suspect_id, {
                threat_score: data.threat_score,
                status: data.status,
                last_seen_location: data.location,
                last_seen_time: formatTime(data.timestamp)
            });
            addConsoleLine(data.log, "cctv-line");
            break;

        case "cctv_unmatched":
            addConsoleLine(data.log, "system-line");
            break;
            
        case "spatial_anomaly":
            updateSuspectState(data.suspect_id, {
                threat_score: data.threat_score,
                status: data.status
            });
            addConsoleLine(data.log, "alert-line");
            addAlert("Spatial Anomaly", data.log, "spatial", data.timestamp);
            break;
            
        case "transaction_processed":
            updateSuspectState(data.suspect_id, {
                threat_score: data.threat_score,
                status: data.status
            });
            if (data.allowed) {
                addConsoleLine(`${data.log} [Token Bucket: ${data.rate_limit_info}]`, "finance-line");
            } else {
                addConsoleLine(data.log, "alert-line");
                addAlert("Mitigation Enforced", `Ration transaction blocked for ${data.name}. Token bucket empty or Lockdown active.`, "rate-limit", data.timestamp);
            }
            break;
            
        case "social_processed":
            updateSuspectState(data.suspect_id, {
                threat_score: data.threat_score,
                status: data.status
            });
            if (data.is_subversive) {
                addConsoleLine(data.log, "alert-line");
                addAlert("Thought Crime", `${data.name} published subversive material: "${data.text.substring(0, 40)}..."`, "thought-crime", data.timestamp);
            } else {
                addConsoleLine(data.log, "social-line");
            }
            break;
            
        case "association_alert":
            // Add associations to suspect cards
            addAssociation(data.suspect_a, data.suspect_b);
            addAssociation(data.suspect_b, data.suspect_a);
            
            addConsoleLine(data.log, "alert-line");
            addAlert("Illicit Assembly", data.log, "assembly", data.timestamp);
            break;

        default:
            console.log("Unhandled message type:", type, data);
    }
}

// Update Kafka state indicators
function updateKafkaStatus(active) {
    kafkaStatusDot.className = "status-dot";
    if (active) {
        kafkaStatusDot.classList.add("pulsing-green");
        kafkaStatusText.textContent = "LIVE";
        kafkaStatusText.className = "indicator-value highlight-cyan";
    } else {
        kafkaStatusDot.classList.add("pulsing-orange");
        kafkaStatusText.textContent = "LOCAL MOCK";
        kafkaStatusText.className = "indicator-value";
    }
}

// Suspect rendering
function renderSuspects() {
    suspectsGrid.innerHTML = "";
    suspects.forEach(s => {
        const card = document.createElement("div");
        card.id = `card-${s.id}`;
        card.className = "suspect-card";
        
        // Determine fill class based on threat score
        const score = s.threat_score;
        let meterClass = "fill-low";
        let statusClass = "conformist";
        if (score >= 70.0) {
            meterClass = "fill-high";
            statusClass = "critical";
        } else if (score >= 30.0) {
            meterClass = "fill-medium";
            statusClass = "suspect";
        }

        // Render association tags
        const associations = s.association_network || [];
        const assocHtml = associations.length > 0 
            ? associations.map(aId => `<span class="assoc-tag">${getSuspectNameById(aId)}</span>`).join("")
            : `<span class="detail-value text-secondary">None</span>`;

        card.innerHTML = `
            <div class="suspect-card-header">
                <div class="suspect-identity">
                    <span class="suspect-name">${s.name}</span>
                    <span class="suspect-id">ID: ${s.id.toUpperCase()}</span>
                </div>
                <span id="badge-${s.id}" class="status-badge ${statusClass}">${s.status}</span>
            </div>

            <div class="threat-meter-section">
                <div class="threat-meter-header">
                    <span>BEHAVIORAL THREAT INDEX</span>
                    <span id="score-text-${s.id}">${score.toFixed(1)}%</span>
                </div>
                <div class="threat-meter-bg">
                    <div id="meter-${s.id}" class="threat-meter-fill ${meterClass}" style="width: ${score}%"></div>
                </div>
            </div>

            <div class="suspect-details-grid">
                <div class="detail-item">
                    <span class="detail-label">Last Seen Coordinate</span>
                    <span id="loc-${s.id}" class="detail-value">${s.last_seen_location || "Unknown"}</span>
                </div>
                <div class="detail-item">
                    <span class="detail-label">Telemetry Time</span>
                    <span id="time-${s.id}" class="detail-value">${s.last_seen_time || "Never"}</span>
                </div>
            </div>

            <div class="association-section">
                <span class="association-label">Biometric Association Web</span>
                <div id="assoc-${s.id}" class="association-tags">
                    ${assocHtml}
                </div>
            </div>

            <div class="suspect-actions">
                <button class="action-btn btn-small" onclick="swipeRationCard('${s.id}')">
                    💳 Swipe Card (Tx)
                </button>
                <button class="action-btn btn-small" onclick="triggerQuickSocial('${s.id}')">
                    🗣️ Compliant Post
                </button>
            </div>
        `;
        suspectsGrid.appendChild(card);
    });
}

function updateSuspectState(id, updates) {
    const suspectIndex = suspects.findIndex(s => s.id === id);
    if (suspectIndex !== -1) {
        suspects[suspectIndex] = { ...suspects[suspectIndex], ...updates };
        
        // Dynamically update DOM elements without full re-render
        const scoreText = document.getElementById(`score-text-${id}`);
        const meter = document.getElementById(`meter-${id}`);
        const badge = document.getElementById(`badge-${id}`);
        const loc = document.getElementById(`loc-${id}`);
        const timeVal = document.getElementById(`time-${id}`);

        if (updates.threat_score !== undefined) {
            scoreText.textContent = `${updates.threat_score.toFixed(1)}%`;
            meter.style.width = `${updates.threat_score}%`;
            
            // Adjust meters
            meter.className = "threat-meter-fill";
            badge.className = "status-badge";
            
            if (updates.threat_score >= 70.0) {
                meter.classList.add("fill-high");
                badge.classList.add("critical");
                badge.textContent = "Critical";
            } else if (updates.threat_score >= 30.0) {
                meter.classList.add("fill-medium");
                badge.classList.add("suspect");
                badge.textContent = "Suspect";
            } else {
                meter.classList.add("fill-low");
                badge.classList.add("conformist");
                badge.textContent = "Conformist";
            }
        }
        
        if (updates.last_seen_location) {
            loc.textContent = updates.last_seen_location;
        }
        if (updates.last_seen_time) {
            timeVal.textContent = updates.last_seen_time;
        }
    }
}

function addAssociation(suspectId, associateId) {
    const sIdx = suspects.findIndex(s => s.id === suspectId);
    if (sIdx !== -1) {
        if (!suspects[sIdx].association_network) {
            suspects[sIdx].association_network = [];
        }
        if (!suspects[sIdx].association_network.includes(associateId)) {
            suspects[sIdx].association_network.push(associateId);
            
            // Re-render association tags
            const container = document.getElementById(`assoc-${suspectId}`);
            if (container) {
                container.innerHTML = suspects[sIdx].association_network
                    .map(aId => `<span class="assoc-tag">${getSuspectNameById(aId)}</span>`).join("");
            }
        }
    }
}

function getSuspectNameById(id) {
    const s = suspects.find(x => x.id === id);
    return s ? s.name : id;
}

// Add logs to terminal console
function addConsoleLine(text, cssClass = "system-line") {
    const line = document.createElement("div");
    line.className = `console-line ${cssClass}`;
    line.textContent = `[${new Date().toLocaleTimeString()}] ${text}`;
    consoleLogs.appendChild(line);
    
    // Auto Scroll console
    consoleLogs.scrollTop = consoleLogs.scrollHeight;
}

// Add alert cards to left column
function addAlert(title, text, type, timestamp) {
    // Remove empty alerts text if present
    const emptyState = document.querySelector(".empty-alerts-state");
    if (emptyState) {
        emptyState.remove();
    }

    const alertCard = document.createElement("div");
    alertCard.className = `alert-item ${type === "spatial" ? "spatial" : ""}`;
    
    alertCard.innerHTML = `
        <div class="alert-item-header">
            <span>${title.toUpperCase()}</span>
            <span class="alert-time">${formatTime(timestamp)}</span>
        </div>
        <div class="alert-item-body">
            ${text}
        </div>
    `;

    alertsContainer.insertBefore(alertCard, alertsContainer.firstChild);

    // Keep alert list capped at 10 items for performance
    if (alertsContainer.children.length > 10) {
        alertsContainer.removeChild(alertsContainer.lastChild);
    }

    alertsCount++;
    alertsCountBadge.textContent = alertsCount;
    alertsCountBadge.style.display = "flex";
}

// Formatting helpers
function formatTime(timestamp) {
    if (!timestamp) return "Never";
    const date = new Date(timestamp * 1000);
    return date.toTimeString().split(" ")[0];
}

// REST API calls: Scenario Triggers
async function triggerScenario(anomalyType) {
    const suspectSelect = document.getElementById("override-suspect-select");
    const suspectId = suspectSelect.value;
    const targetName = getSuspectNameById(suspectId);

    addConsoleLine(`[SYSTEM] Sending manual command override [${anomalyType.toUpperCase()}] for target: ${targetName}...`, "system-line");
    
    try {
        const response = await fetch("/api/anomaly", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ suspect_id: suspectId, anomaly_type: anomalyType })
        });
        const result = await response.json();
        
        if (response.ok) {
            addConsoleLine(`[SYSTEM] Command confirmation received. Telemetry processing initiated.`, "system-line");
        } else {
            addConsoleLine(`[ERROR] Command rejected: ${result.detail}`, "alert-line");
        }
    } catch (e) {
        addConsoleLine(`[ERROR] Network timeout or connection refused: ${e}`, "alert-line");
    }
}

// Quick triggers for suspect cards
async function swipeRationCard(suspectId) {
    const targetName = getSuspectNameById(suspectId);
    addConsoleLine(`[SYSTEM] Card Swipe telemetry simulation started for: ${targetName}`, "system-line");
    
    try {
        const response = await fetch("/api/rate-limit-test", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                suspect_id: suspectId,
                merchant: "Government Ration Dispensary",
                amount: 25.00
            })
        });
        const result = await response.json();
        
        if (response.ok) {
            if (result.allowed) {
                addConsoleLine(`[RATE LIMIT TEST] Transaction Approved. Redis count: ${result.current_count}/${result.max_requests}`, "finance-line");
            } else {
                addConsoleLine(`[RATE LIMIT TEST] Transaction REJECTED. Threat Score: ${result.threat_score}% (Limit: ${result.current_count}/${result.max_requests})`, "alert-line");
            }
        }
    } catch (e) {
        addConsoleLine(`[ERROR] Request failed: ${e}`, "alert-line");
    }
}

async function triggerQuickSocial(suspectId) {
    const targetName = getSuspectNameById(suspectId);
    addConsoleLine(`[SYSTEM] Simulating normal public check-in for: ${targetName}`, "system-line");
    
    try {
        // We simulate a compliant message via normal social trigger
        const response = await fetch("/api/rate-limit-test", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                suspect_id: suspectId,
                merchant: "Ministry Storehouse",
                amount: 5.50
            })
        });
        const result = await response.json();
        if (response.ok) {
            addConsoleLine(`[SYSTEM] Transaction logged for compliant post verification. Status checked.`, "system-line");
        }
    } catch (e) {
        addConsoleLine(`[ERROR] Request failed: ${e}`, "alert-line");
    }
}

// UI Event Listeners
clearConsoleBtn.addEventListener("click", () => {
    consoleLogs.innerHTML = `<div class="console-line system-line">[SYSTEM] Console cleared. Listening for telemetry...</div>`;
});

document.querySelectorAll(".btn-anomaly").forEach(btn => {
    btn.addEventListener("click", () => {
        const anomalyType = btn.getAttribute("data-anomaly");
        triggerScenario(anomalyType);
    });
});

// Start WebSockets Connection
window.onload = () => {
    connectWebSocket();
};
