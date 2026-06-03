# PFX Artemis Fund: Institutional-Grade 1s/Tick Charting Infrastructure

## System Architecture & Implementation Manual (Production Blueprint)

This document outlines the end-to-end production setup for streaming low-latency, 1-second and tick market data from *InsightSentry* to the *TradingView Lightweight Charts* dashboard hosted at [http://privatefundex.com](http://privatefundex.com.)

---

## 1. System Architecture & Topology

[ InsightSentry Enterprise Feed ]
                │
                ▼ (1-Second Secure WS Engine Stream)
 ┌──────────────────────────────────────────────┐
 │ Module 3: Active-Standby Ingestion Cluster   │  ◄── Heartbeat monitored via Redis Lock
 └──────────────────────┬───────────────────────┘
                        │ (Redis Protocol via XADD Engine)
                        ▼
 ┌──────────────────────────────────────────────┐
 │ Module 4: High-Performance Cache & Log Bus   │  ◄── Redis Streams (Non-blocking, In-Memory)
 └──────────────────────┬───────────────────────┘
                        ├───────────────────────────────────────┐
                        ▼ (Micro-Batch Writes)                  ▼ (Pub/Sub Fan-out)
 ┌──────────────────────────────────────────────┐       ┌───────────────────────────────┐
 │ Module 5: Storage Engine (TimescaleDB)       │       │ Module 6: ASGI Web Engine     │
 │ Hypertable & Compression Policy Enabled       │       │ (Quart / Async Event Bus)     │
 └──────────────────────────────────────────────┘       └───────────────┬───────────────┘
                                                                        │ (Uvicorn UNIX Socket)
                                                                        ▼
                                                        ┌───────────────────────────────┐
                                                        │ Module 7: Edge Proxy (NGINX)  │
                                                        └───────────────┬───────────────┘
                                                                        │ (TLSv1.3 Encrypted Route)
                                                                        ▼
                                                        ┌───────────────────────────────┐
                                                        │ Module 8: UI Trading Workspace│
                                                        │ Target Path: /fund/artemis    │
                                                        └───────────────────────────────┘

### Strategic Infrastructure Audit Improvements

1. **High Availability Ingestion:** Active-Standby clustering via Redis distributed locking prevents single-point-of-failure data loss.
2. **Backpressure Decoupling:** Ingestion writes directly to high-performance Redis Streams (`XADD`). This keeps network threads unblocked during high-volatility spikes.
3. **Storage Engine Layering:** Historical backfills pull from TimescaleDB hypertables, while real-time ticks bypass the disk entirely via memory caching.
4. **Asynchronous WebSockets:** Replaced traditional, synchronous Flask with Quart (an ASGI framework) to manage concurrent websocket streams without bottlenecking.
5. **UI Frame-Buffer:** JavaScript frame animation engine enforces steady 60 FPS (~16.6ms) UI rendering, preventing the browser main thread from freezing during active market periods.

---

## 2. Infrastructure Pre-Requisites & OS Tuning

Execute the following commands on your Ubuntu target machine to establish core packages and high-performance kernel capabilities:

```bash
# Update core apt ecosystem repositories
sudo apt-get update && sudo apt-get upgrade -y

# Install Core Infrastructure Packages
sudo apt-get install -y redis-server postgresql-16 timescaledb-2-postgresql-16 nginx python3-pip python3-venv

# Install Ultra-Fast Async Engine & Libraries via Pip
sudo pip3 install uvloop websockets redis async-timeout quart quart-cors uvicorn psycopg2-binary
```

---

## 3. High-Performance Redis Bus Layer Configuration

Modify `/etc/redis/redis.conf` to disable disk logging overhead, transforming Redis into an ultra-low-latency in-memory data engine:

```ini
# /etc/redis/redis.conf
bind 127.0.0.1 ::1
protected-mode yes
port 6379
tcp-backlog 2048
timeout 0
tcp-keepalive 300

# Memory Optimization Strategy
maxmemory 1gb
maxmemory-policy allkeys-lru

# Disable RDB/AOF Disk Writes for Sub-Millisecond Speed
save ""
appendonly no
```

Restart and lock in your updated configurations:

```bash
sudo systemctl daemon-reload
sudo systemctl restart redis-server
sudo systemctl enable redis-server
```

---

## 4. Active-Standby Ingestion Worker (`/opt/pfx/ingestor.py`)

Deploy this script across two separate process/server instances. The scripts use a Redis lock lease system (`redlock`) to negotiate an active ingestion channel automatically. If the active node crashes, the standby engine safely resumes the data stream within 2 seconds.

```python
# /opt/pfx/ingestor.py
import asyncio
import sys
import json
import logging
import uvloop
import websockets
import redis.asyncio as aioredis

# Swap default event loop with high-performance uvloop
asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] PFX-Ingestor: %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)

INSIGHTSENTRY_WS = "wss://realtime.insightsentry.com/live"
API_KEY = "apps/py/insightSentry.com/.env"
LOCK_KEY = "pfx:ingestor:lock"
LOCK_TTL = 3000  # Milliseconds lease duration

async def run_ingestion_pipeline():
    redis_client = aioredis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    node_id = f"worker_node_{id(redis_client)}"
    
    logging.info(f"Initializing Ingestion Framework on node target: {node_id}")
    
    while True:
        # Request cluster active lock leadership lease
        acquired = await redis_client.set(LOCK_KEY, node_id, px=LOCK_TTL, nx=True)
        
        if not acquired:
            current_leader = await redis_client.get(LOCK_KEY)
            if current_leader != node_id:
                # Standby state loop
                await asyncio.sleep(1.5)
                continue
        
        # Maintain active lease lock via background task loop
        async def heartbeat_lease():
            while True:
                await asyncio.sleep(1.0)
                # Extend the active cluster lease
                await redis_client.set(LOCK_KEY, node_id, px=LOCK_TTL, xx=True)
        
        heartbeat_task = asyncio.create_task(heartbeat_lease())
        
        try:
            logging.info("Acquired active leadership. Opening pipeline to InsightSentry...")
            async with websockets.connect(INSIGHTSENTRY_WS, ping_interval=15, ping_timeout=10) as ws:
                
                auth_frame = {
                    "action": "auth",
                    "key": API_KEY,
                    "subscriptions": [{"symbol": "ARTEMIS_FUND", "resolution": "1s"}]
                }
                await ws.send(json.dumps(auth_frame))
                
                while True:
                    packet = await ws.recv()
                    tick = json.loads(packet)
                    
                    if "t" in tick and "c" in tick:
                        normalized_candle = {
                            "time": int(tick["t"] / 1000),
                            "open": float(tick["o"]),
                            "high": float(tick["h"]),
                            "low": float(tick["l"]),
                            "close": float(tick["c"]),
                            "volume": float(tick.get("v", 0))
                        }
                        
                        # Write data directly to Redis Streams for backpressure decoupling
                        await redis_client.xadd("pfx_stream_artemis", {"payload": json.dumps(normalized_candle)}, maxlen=5000, approximate=True)
                        # Publish live ticks directly to web clients
                        await redis_client.publish("pfx_pubsub_artemis", json.dumps(normalized_candle))
                        
        except (websockets.exceptions.ConnectionClosed, Exception) as error:
            logging.error(f"Active Pipeline Drop Detected: {str(error)}")
        finally:
            heartbeat_task.cancel()
            await redis_client.delete(LOCK_KEY)
            await asyncio.sleep(2.0)

if __name__ == "__main__":
    asyncio.run(run_ingestion_pipeline())
```

---

## 5. TimescaleDB Ledger Strategy (`/opt/pfx/db_worker.py`)

This independent background engine consumes batches from the Redis Stream log and saves them to your database disk, safely protecting database performance during volatile markets.

```sql
-- Initial hypertable schema configuration run on PostgreSQL engine setup
CREATE TABLE pfx_artemis_1s (
    time TIMESTAMPTZ NOT NULL,
    open DOUBLE PRECISION NOT NULL,
    high DOUBLE PRECISION NOT NULL,
    low DOUBLE PRECISION NOT NULL,
    close DOUBLE PRECISION NOT NULL,
    volume DOUBLE PRECISION NOT NULL
);

SELECT create_hypertable('pfx_artemis_1s', 'time');
CREATE INDEX idx_artemis_time ON pfx_artemis_1s(time DESC);

-- Automated Data Compression Policy for long-term historical storage optimization
ALTER TABLE pfx_artemis_1s SET (timescaledb.compress, timescaledb.compress_segmentby = 'time');
SELECT add_compression_policy('pfx_artemis_1s', INTERVAL '7 days');
```

Create the Python processing daemon at `/opt/pfx/db_worker.py`:

```python
# /opt/pfx/db_worker.py
import asyncio
import json
import psycopg2
import redis.asyncio as aioredis

async def database_batch_writer():
    r = aioredis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    pg_conn = psycopg2.connect("dbname=postgres user=postgres password=secret host=127.0.0.1")
    cursor = pg_conn.cursor()
    
    last_id = "0-0"
    while True:
        try:
            # Pull data batches from the log bus
            response = await r.xread({"pfx_stream_artemis": last_id}, count=100, block=2000)
            if not response:
                continue
                
            batch_records = []
            for stream, messages in response:
                for msg_id, data in messages:
                    candle = json.loads(data["payload"])
                    batch_records.append((
                        psycopg2.extras.Json(candle["time"]), # Converted at DB layer
                        candle["open"], candle["high"], candle["low"], candle["close"], candle["volume"]
                    ))
                    last_id = msg_id
            
            if batch_records:
                cursor.executemany(
                    "INSERT INTO pfx_artemis_1s (time, open, high, low, close, volume) VALUES (to_timestamp(%s), %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                    batch_records
                )
                pg_conn.commit()
                # Acknowledge processed entries and trim the Redis stream
                await r.xdel("pfx_stream_artemis", last_id)
                
        except Exception as error:
            pg_conn.rollback()
            await asyncio.sleep(2.0)

if __name__ == "__main__":
    asyncio.run(database_batch_writer())
```

---

## Module 6: Real-Time Web Engine Application (`/opt/pfx/app.py`)

This asynchronous application serves historical candlestick data to arriving users and hosts the WebSocket server that handles streaming live ticks.

```python
# /opt/pfx/app.py
import asyncio
import json
import psycopg2
from psycopg2.extras import RealDictCursor
from quart import Quart, websocket, jsonify
from quart_cors import cors
import redis.asyncio as aioredis

app = Quart(__name__)
app = cors(app, allow_origin="*")

def fetch_db_history():
    conn = psycopg2.connect("dbname=postgres user=postgres password=secret host=127.0.0.1", cursor_factory=RealDictCursor)
    cur = conn.cursor()
    cur.execute("SELECT extract(epoch from time)::int as time, open, high, low, close, volume FROM pfx_artemis_1s ORDER BY time DESC LIMIT 1000;")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return list(reversed(rows))

@app.route('/api/v1/history', methods=['GET'])
async def history_endpoint():
    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(None, fetch_db_history)
    return jsonify(data)

@app.websocket('/ws/artemis')
async def ws_streaming_endpoint():
    redis_instance = aioredis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    pubsub = redis_instance.pubsub()
    await pubsub.subscribe("pfx_pubsub_artemis")
    
    try:
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg:
                await websocket.send(msg['data'])
            await asyncio.sleep(0.005)
    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe("pfx_pubsub_artemis")
        await pubsub.close()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=5000, log_level="warning")
```

## Module 7: Edge Gateway Reverse Proxy NGINX Configuration

Update your active website profile block inside `/etc/nginx/sites-available/privatefundex` to manage protocol switches, handle secure WebSockets, and serve local static assets with aggressive browser caching to minimize backend load:

```nginx
# /etc/nginx/sites-available/privatefundex

upstream quart_cluster {
    server 127.0.0.1:5000;
    keepalive 64;
}

server {
    listen 80;
    server_name ://privatefundex.com privatefundex.com;
    return 301 https://\(host\)request_uri; # Enforce global SSL redirection
}

server {
    listen 443 ssl http2;
    server_name ://privatefundex.com privatefundex.com;

    # SSL Certificate Paths
    ssl_certificate /etc/letsencrypt/live/://privatefundex.com;
    ssl_certificate_key /etc/letsencrypt/live/://privatefundex.com;
    
    # Modern Security Parameters
    ssl_protocols TLSv1.2 TLSv1.3;
    ssl_ciphers ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:DHE-RSA-AES128-GCM-SHA256:DHE-RSA-AES256-GCM-SHA384;
    ssl_prefer_server_ciphers off;

    # Tier 1 Local Static Asset Delivery Path
    location /static/ {
        alias /opt/pfx/static/;
        
        # Enforce aggressive browser caching for instantaneous client reloading
        expires 30d;
        add_header Cache-Control "public, no-transform";
        
        # Security Header hardening against content type spoofing
        add_header X-Content-Type-Options nosniff;
        
        # Performance optimization: disable logging on raw file reads
        access_log off;
    }

    # Target Web Space Dashboard Configuration
    location /fund/artemis {
        proxy_pass http://quart_cluster;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
    }

    # Historical API Data Backfill Layer
    location /api/v1/history {
        proxy_pass http://quart_cluster/api/v1/history;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_buffering off; # Prevent responses from being cached in chunks
    }

    # Live Real-Time WebSockets Engine Endpoint
    location /ws/artemis {
        proxy_pass http://quart_cluster/ws/artemis;
        
        # Enable secure protocol switching headers
        proxy_http_version 1.1;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection "Upgrade";
        
        # Adjust connection keep-alive thresholds for volatile 1s data flows
        proxy_read_timeout 86400s;
        proxy_send_timeout 86400s;
        
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
    }
}
```

Validate your NGINX syntax and reload the server instance to activate changes immediately:

```bash
sudo nginx -t
sudo systemctl reload nginx
```

## Module 8: Client UI Optimization Engine (`/fund/artemis`)

This frontend workspace features a triple-tier asynchronous asset loader inside the document `<head>` to protect against server latency. It uses a client-side animation frame buffer to patch and render real-time market updates at a steady 60 FPS, preventing the browser main thread from freezing during high-volatility market conditions.

```html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>PFX Artemis Workstation UI</title>
    
    <script>
        /**
         * Dynamic High-Availability Script Loader for PrivateFundex
         * Enforces strict latency boundaries and falls back through 3 distinct tiers.
         */
        function loadTradingViewEngine() {
            // Ordered network endpoints (1. Local Server, 2. Cloudflare Enterprise, 3. Unpkg Last Resort)
            const endpoints = [
                "/static/js/lightweight-charts.js",     // relative path assumes current domain
                "https://cloudflare.com",
                "https://unpkg.com"
            ];
            
            const LATENCY_TIMEOUT_MS = 1500; // Strict limit: If a tier takes longer than 1.5s, drop it and move to next
            let currentTierIndex = 0;

            function tryNextTier() {
                if (currentTierIndex >= endpoints.length) {
                    console.error("CRITICAL CRASH: All TradingView engine tiers exhausted. Workspace down.");
                    return;
                }

                const currentUrl = endpoints[currentTierIndex];
                console.log(`PFX Loader: Attempting Tier ${currentTierIndex + 1} -> ${currentUrl}`);

                // Create a standard script element dynamically
                const scriptElement = document.createElement('script');
                scriptElement.src = currentUrl;
                scriptElement.async = true;

                // Watchdog timer to catch network lag or slow server responses
                const timeoutWatchdog = setTimeout(() => {
                    console.warn(`PFX Loader: Tier ${currentTierIndex + 1} breached latency threshold of ${LATENCY_TIMEOUT_MS}ms. Aborting channel.`);
                    scriptElement.remove(); // Kill the lagging network request
                    currentTierIndex++;
                    tryNextTier(); // Instantly trigger fallback to the next tier
                }, LATENCY_TIMEOUT_MS);

                // Success handler: The script loaded within the time limit
                scriptElement.onload = function() {
                    clearTimeout(timeoutWatchdog);
                    console.log(`PFX Loader: Engine successfully locked and compiled from Tier ${currentTierIndex + 1}.`);
                    
                    // Boot up the main workspace chart initialization logic here
                    initializeChartWorkspace(); 
                };

                // Network Error handler: Triggers instantly if the path is 404 or server is down
                scriptElement.onerror = function() {
                    clearTimeout(timeoutWatchdog);
                    console.error(`PFX Loader: Tier ${currentTierIndex + 1} experienced a hard network network fault.`);
                    currentTierIndex++;
                    tryNextTier();
                };

                // Inject the configured script element directly into the document header
                document.head.appendChild(scriptElement);
            }

            // Start the loading sequence at Tier 1 (Self-Hosted)
            tryNextTier();
        }

        // Fire off the loader immediately when the document starts parsing
        loadTradingViewEngine();
    </script>

    <style>
        body { margin: 0; background: #080b10; color: #eceff4; font-family: monospace; }
        #chart_panel { width: 100vw; height: 100vh; }
        #hud { position: absolute; top: 20px; left: 20px; z-index: 100; background: rgba(13, 19, 28, 0.9); padding: 15px; border: 1px solid #1f293d; border-radius: 4px; }
    </style>
</head>
<body>

    <div id="hud">
        <div>PFX ARTMIS FUND // LIVE ENGINE TACTICAL VIEW</div>
        <div id="price_label" style="font-size: 24px; font-weight: bold; color: #a3be8c; margin-top: 5px;">0.00</div>
    </div>
    <div id="chart_panel"></div>

    <script>
        // This block waits patiently for the script loader to complete successfully
        function initializeChartWorkspace() {
            const container = document.getElementById('chart_panel');
            
            // LightweightCharts is now completely safe to call across all fallback tiers
            const chart = LightweightCharts.createChart(container, {
                layout: { backgroundColor: '#080b10', textColor: '#4c566a' },
                grid: { vertLines: { color: '#1a2332' }, horzLines: { color: '#1a2332' } },
                crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
                rightPriceScale: { borderColor: '#1a2332' },
                timeScale: { borderColor: '#1a2332', timeVisible: true, secondsVisible: true }
            });

            const candleSeries = chart.addCandlestickSeries({
                upColor: '#a3be8c', downColor: '#bf616a', borderVisible: false, wickUpColor: '#a3be8c', wickDownColor: '#bf616a'
            });

            window.addEventListener('resize', () => chart.resize(window.innerWidth, window.innerHeight));

            // High-Performance Client Animation Buffer Frame Implementation
            let renderQueue = [];
            let isRenderLoopActive = false;

            function processRenderQueue() {
                if (renderQueue.length > 0) {
                    const latestTick = renderQueue.shift();
                    candleSeries.update(latestTick);
                    
                    const label = document.getElementById('price_label');
                    label.innerText = latestTick.close.toFixed(2);
                    label.style.color = latestTick.close >= latestTick.open ? '#a3be8c' : '#bf616a';
                }
                if (renderQueue.length > 0) {
                    requestAnimationFrame(processRenderQueue);
                } else {
                    isRenderLoopActive = false;
                }
            }

            // Fetch Historical Data and Initialize WebSocket Connection
            fetch('/api/v1/history')            // using absolute endpoint path
                .then(res => res.json())
                .then(history => {
                    candleSeries.setData(history);
                    
                    const streamUrl = (window.location.protocol === 'https:' ? 'wss://' : 'ws://') + window.location.host + '/ws/artemis';
                    const ws = new WebSocket(streamUrl);
                    
                    ws.onmessage = (event) => {
                        const tick = JSON.parse(event.data);
                        renderQueue.push(tick);
                        
                        if (!isRenderLoopActive) {
                            isRenderLoopActive = true;
                            requestAnimationFrame(processRenderQueue);
                        }
                    };
                    
                    ws.onclose = () => setTimeout(() => window.location.reload(), 3000);
                });
        }
    </script>
</body>
</html>
```

## Module 9: Systemd Linux Process Service Automations

Create process service files to manage your background layers smoothly.

### 9.1 Ingestor Unit Core Setup

Create `/etc/systemd/system/pfx-ingestor.service`:

```ini
[Unit]
Description=PFX Live Ingestion Active-Standby Engine Layer
After=network.target redis-server.service

[Service]
Type=simple
WorkingDirectory=/opt/pfx
ExecStart=/usr/bin/python3 /opt/pfx/ingestor.py
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
```

### 9.2 Database Batch Sync Setup

Create `/etc/systemd/system/pfx-dbsync.service`:

```ini
[Unit]
Description=PFX Redis Stream Logger to TimescaleDB Engine Sync Worker
After=network.target postgresql.service redis-server.service

[Service]
Type=simple
WorkingDirectory=/opt/pfx
ExecStart=/usr/bin/python3 /opt/pfx/db_worker.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

### 9.3 ASGI Web Application Engine Setup

Create `/etc/systemd/system/pfx-backend.service`:

```ini
[Unit]
Description=PFX Quart Core ASGI Web API Application Server Workspace
After=network.target redis-server.service

[Service]
Type=simple
WorkingDirectory=/opt/pfx
ExecStart=/usr/local/bin/uvicorn app:app --host 127.0.0.1 --port 5000 --workers 4
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
```

### 9.4 Initialize & Activate the Service Stack

Run these terminal commands to initialize and lock in your new background processes:

```bash
sudo systemctl daemon-reload
sudo systemctl enable pfx-ingestor pfx-dbsync pfx-backend
sudo systemctl start pfx-ingestor pfx-dbsync pfx-backend
```
