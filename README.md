# Live algorithmic trading application

The planned application takes a live market update all the way to a broker order. It will use equity and futures data to build candles, run independent trading strategies, check whether the account can take a proposed trade, and track the resulting order and position. The current implementation reaches the five-minute candle stage for the configured Upstox equities.

## Planned application overview

The [stage descriptions](design_documents/stages%20description.docx) explain what each stage owns. The [architecture diagram](design_documents/live%20orders%20and%20signal%20generation.drawio) shows the handoffs. The archive and candle builder are parallel consumers of the same feed. The planned trading path continues from the candle builder.

| Stage | Role in the planned application | Current status |
| --- | --- | --- |
| 1. Fetch market data | Subscribe to a provider and pass its updates into ingestion. The design allows another provider to supply the same downstream system. | The Upstox collector subscribes to three equities by default and decodes the V3 binary feed. |
| 2. Normalize and validate | Map broker-specific fields such as `ltp` to a shared name such as `last_trade_price`, check each event, and assign an ID. A stable ID lets the system recognize a replay and trace the data behind a future trading decision. | Implemented for Upstox quote and market-status events. |
| 3. Distribute and archive events | Kafka buffers updates for independent consumers. One consumer stores the event history in TimescaleDB while another builds the inputs for strategies. Each can resume from its own position in the stream. | Both consumer paths are implemented. |
| 4. Generate candles and order flow | Produce open, high, low, close, and volume (OHLCV) for equities and stock futures. The plan pairs these bars with buy/sell volume percentages so strategies can use futures activity as context for equity trades. | Five-minute candles and uptick, downtick, and unchanged-price volume percentages are implemented. These measure the direction of price changes. Buyer/seller attribution and a configured futures feed are planned capabilities. |
| 5. Evaluate strategies | Each strategy subscribes to finalized candles, maintains its own state, and emits a signal when its conditions are met. The signal identifies a proposed trade for risk review. | Planned. The design leaves individual strategies and entry rules open. |
| 6. Validate trades and size positions | Check available funds, the strategy's capital allocation, exposure, and position limits. Determine the permitted quantity, suppress duplicate signals, and prevent re-entry when the same strategy already holds that instrument. Only approved trades proceed to order generation. | Planned. |
| 7. Manage orders and positions | Create an order intent for the approved quantity, assign an order ID, submit it to the broker, and track its state and the resulting position. Retries and reconciliation let the application check its local order record against the broker's record after an interruption. | Planned. The written notes specify market orders for the initial version. The diagram also depicts bracket orders. Their rollout remains unspecified. |

For example, a future strategy could receive a completed equity candle, consult the corresponding futures volume data, and emit an entry signal. If that strategy already holds the equity, the risk stage would stop the signal there. Otherwise it would check the account limits and size the trade. An approved quantity would then reach order management for submission and tracking.

## Implemented market data pipeline

For example, a single Upstox message can contain updates for both RELIANCE and TCS. The collector gives the message one capture ID. The normalizer emits a separate quote event for each instrument. Two workers then read those events independently. One preserves the individual quotes for inspection, and the other combines trades for each instrument into its own five-minute candles.

## How data moves

```mermaid
flowchart LR
    A[Upstox login] -->|access token| B[Live WebSocket collector]
    B -->|decoded feed message| D[Normalize and validate]
    C[Saved JSONL capture] -->|file replay| D
    D --> P[Kafka producer]
    P --> Q[market.quotes.v1]
    P --> S[market.status.v1]
    Q --> W[Event writer]
    S --> W
    Q --> H[Candle builder]
    W --> E[(market_events)]
    H --> F[(5mins_candle)]
```

| Component | What it does |
| --- | --- |
| [Windows launcher](Start%20Live%20Market.cmd) | Starts Docker Desktop if needed, stops the file publisher, builds and starts both consumers and their dependencies, installs Firefox for Playwright, requests a fresh login, then runs the collector in the foreground. |
| [Upstox login](data_fetch/upstox/auto_login.py) | Opens Firefox, automates the mobile number, time-based one-time password (TOTP), and PIN steps, receives the OAuth code at the local callback URL, and exchanges it for a cached access token. Running the module without `--fresh-login` lets it reuse a valid token. |
| [Live collector](data_fetch/upstox/data_retrival.py) | Validates the token, requests an authorized WebSocket URL, subscribes to the configured instruments, and decodes Market Data Feed V3 protobuf messages. It timestamps each decoded message in UTC, assigns a capture ID, and waits for Kafka delivery before reading the next frame. |
| [Normalizer](ingestion_normalization/normalization.py) and [validator](ingestion_normalization/validation.py) | Convert the broker payload into version 1 events. A quote carries an instrument key and available trade, depth, session, or broker candle fields. A status event carries a market segment and its status. Validation checks timestamps, numeric values, quantities, and candle consistency. The normalizer reports rejected entries and can still emit valid siblings from the same message. |
| [Publisher](pipeline/publisher.py) | Routes each normalized event to its topic, keyed by source and instrument or segment. Live collection calls this code directly. In replay mode the same module follows an append-only capture file and saves the byte offset after publishing a batch. Event IDs are deterministic for a given capture and entity, including older captures without a stored capture ID. |
| [Kafka and topic setup](compose.yaml) | A single local broker buffers events so each worker can consume at its own pace. The one-shot `topics` service creates the quote and status topics, each with one partition. Host processes connect to `127.0.0.1:29092` and containers use `kafka:9092`. |
| [Event writer](pipeline/writer.py) and [event schema](pipeline/schema.sql) | The `timescale-writer` consumer reads both topics, validates each event and its topic, and inserts batches into the `market_events` hypertable. Each row includes searchable metadata and the full normalized JSON payload. The writer commits Kafka offsets after the database transaction succeeds. The primary key on receipt time and event ID suppresses duplicate inserts on retry. |
| [Candle builder](pipeline/candle_builder.py) and [candle schema](pipeline/candles.sql) | A separate consumer reads the quote topic. It calculates prices and volume, stores its next Kafka offset alongside each batch of updates, and resumes from that database checkpoint. A PostgreSQL advisory lock allows one active builder. |
| [Container build](pipeline/Dockerfile) and [Compose stack](compose.yaml) | The Python 3.12 worker image packages the normalization and pipeline code with its [worker dependencies](pipeline/requirements.txt). Compose runs Kafka, TimescaleDB, workers, and an optional Adminer database viewer. Named volumes persist Kafka data, the database, and the replay checkpoint across container restarts. |

The [Fyers login file](data_fetch/fyers/auto_login.py) is an empty placeholder. Upstox is the implemented feed.

## Run live collection on Windows

Use PowerShell in the repository root. You need Python 3.12, Docker Desktop with Docker Compose, and an Upstox API application with a registered local redirect URI.

1. Create the host environment and install the [collector dependencies](req.txt).

   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\python.exe -m pip install -r req.txt
   New-Item -ItemType Directory -Force private_data | Out-Null
   ```

2. Set the following values in `private_data/.env`. The callback URL must match the URI registered with Upstox. Use the TOTP setup secret for `TOTP_KEY`. The login script generates the rotating code from it.

   ```dotenv
   API_KEY=<Upstox API key>
   SECRET_KEY=<Upstox API secret>
   URL=http://127.0.0.1:8080/
   MOBILE_NO=<registered mobile number>
   TOTP_KEY=<TOTP setup secret>
   PIN=<Upstox PIN>
   ```

   Login saves the token to `private_data/access_token.txt` by default. Set `TOKEN_FILE` to choose another filename. Git ignores the private directory. Compose reads its database password separately from `MARKET_DB_PASSWORD` in the shell or the root Compose `.env` and defaults to `local-market`.

3. Run the launcher.

   ```powershell
   & '.\Start Live Market.cmd'
   ```

   After login, look for the WebSocket connection message, the subscribed instruments, and incoming `LIVE DATA` lines. The default subscription uses `full` mode for RELIANCE, TCS, and NHPC. Edit `INSTRUMENT_KEYS` or `MODE` in the [collector](data_fetch/upstox/data_retrival.py) to change the subscription. Live collection publishes directly to Kafka and prints decoded messages to the console. The JSONL file used for replay comes from a previously saved capture.

Press **Ctrl+C** to stop the foreground collector. Run `docker compose stop` to stop the background services. For connection problems, the collector normally retries after five seconds. A rejected authorization (HTTP 401 or 403) or a publishing failure stops collection. For authorization errors, check the login configuration and obtain a fresh token. For delivery errors, inspect Kafka and the topic setup with `docker compose logs kafka topics`.

## Replay a capture without a broker login

Place an existing raw capture at `market_data/live_market_data.jsonl`. Each newline-terminated JSON object must contain a timezone-aware `received_at` and a `data` object with the decoded Upstox message. A stored `capture_id` is optional. For example, this single line represents one trade update.

```json
{"received_at":"2025-01-02T04:00:01+00:00","data":{"feeds":{"NSE_EQ|INE002A01018":{"ltpc":{"ltp":1250.5,"ltt":"1735790400000"}}}}}
```

With the live collector stopped, start the replay publisher and both workers.

```powershell
docker compose --profile file-replay up -d --build publisher timescale-writer candle-builder
docker compose logs -f publisher timescale-writer candle-builder
```

The publisher follows the file even after reaching its end. It waits for a newline before processing the final line and resumes from its saved byte offset on restart. Keep the input append-only while using that checkpoint. To stop replay, run `docker compose --profile file-replay stop`.

To inspect normalization alone, run the following command with a new output filename. It reads the capture once, writes one canonical event per line, and requires neither Kafka nor TimescaleDB.

```powershell
.\.venv\Scripts\python.exe -m ingestion_normalization.normalization market_data/live_market_data.jsonl market_data/normalized-preview.jsonl
```

## Read the results

Open a SQL session inside the database container.

```powershell
docker compose exec timescaledb psql -U market -d market
```

Inspect recent events and completed candles with these queries. For a browser interface, run `docker compose up -d db-viewer` and open [Adminer](http://127.0.0.1:8081). Select PostgreSQL, use server `timescaledb`, and enter `market` for both user and database with the configured database password.

```sql
SELECT received_at, event_type, source_instrument_id, market_segment,
       payload->>'last_trade_price' AS price, payload->>'status' AS status
FROM market_events
ORDER BY received_at DESC
LIMIT 20;

SELECT candle_start, source_instrument_id, open, high, low, close,
       volume, volume_partial
FROM "5mins_candle"
ORDER BY candle_start DESC, source_instrument_id
LIMIT 20;
```

### How to interpret a five-minute candle

- **Price and time.** The builder uses the last trade price and exchange trade time. A trade at 09:16 IST belongs to the 09:15–09:20 window. The earliest trade supplies the open, the latest supplies the close, and Kafka offset breaks ties for equal trade times. High and low are the observed extremes. Quotes missing a trade price or trade time can appear in the archive without contributing a candle.
- **Volume.** The feed reports cumulative session volume. The builder differences successive observations within the same Indian calendar day and assigns each increase to uptick, downtick, or unchanged-price volume according to the price movement. These buckets describe price direction. The first observation establishes a baseline. Missing or decreasing counters and increments spanning windows can set `volume_partial`, indicating incomplete or uncertain attribution.
- **Completion and corrections.** In-progress prices live in `candle_state_5m`, volume totals in `candle_volume`, and the last usable counter in `volume_baseline`. The builder saves progress in `candle_offsets`. Once it catches up to the Kafka partition and the window has ended plus a ten-second grace period, the row becomes visible in the `candles_5m` view and triggers copy it to the persistent `"5mins_candle"` table. Late quotes can revise a completed candle when their original receipt time falls within the correction period, which defaults to 24 hours after window end. The worker settings are `CANDLE_GRACE_SECONDS` and `CANDLE_CORRECTION_SECONDS`.
