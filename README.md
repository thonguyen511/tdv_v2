# TDV v2 — Autonomous TradingView Universe Discovery & 20-Node Dynamic Scraper

`tdv v2` unifies symbol discovery, multi-signal ticker filtering, dynamic 20-node work-stealing OHLCV + Corporate Events scraping (`1,000,000` bars across `1D, 1W, 1M, 1, 5, 15, 60, 240`), zero-collision per-exchange CSV logging (`log/{EXCHANGE}_{yyyy}.csv`), and a **zero-cron Peer-to-Peer Kaggle Standby Relay Chain** backed by a single unified Hugging Face Storage Bucket (`thonguyen511/tdv_v2`).

## Key Capabilities

- **Clean-Slate Universe Lifecycle (`tdv/universe_sync.py`, `tdv/catalog.py`):**
  - Locked `353`-exchange seed (`only-exchange.csv` <-> `control/only-exchange.csv` auto-synced).
  - Fast `symbol_search/v3` harvesting with 1-request `symbols_remaining` overflow subdivision + bulk Scanner & 8-socket WebSocket `quote_add_symbols` verification.
  - Permanent `(chunk_idx, root_slot, contract_seq)` immutability — symbols never swap positions or shift across chunks across weekly rescans, delistings, or metadata renames.
  - Instant `O(1)` retrieval table at `control/symbol_index.csv`.
- **`map.json`-Free Dynamic Work-Stealing Queue (`tdv/task_queue.py`):**
  - Tiered Exchange-Contiguous LPT task manifest (`control/queue/{run_tag}/manifest.json`).
  - Zero-overlap Disjoint-File `(uploaded_at, node_id)` Mutex with `45m` lease TTL, `10m` background heartbeat, and pre-commit lease fencing.
- **Zero-Collision Shared Per-Exchange Logs (`tdv/exchange_log.py`):**
  - `353` individual exchange logs (`log/{EXCHANGE}_{yyyy}.csv`) + `log/discovery_{yyyy}.csv`.
  - Disjoint per-chunk delta shards (`control/log_deltas/...`) compacted by a mutex-guarded single writer.
- **Zero GitHub `cron` — Direct Kaggle-to-Kaggle Standby Relay (`tdv/standby_clock.py`):**
  - Peer-to-peer `11h` Kaggle standby chain (`Acc 0 -> 1 -> 2 -> 3 -> 0`), calling GitHub REST API (`TRIGGER_WEEKLY`) strictly on the final Monday `00:00 UTC` hop.
