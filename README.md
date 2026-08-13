# Contrabass

A distributed key-value database built from scratch in Go, powered by the Raft consensus protocol.

Like its namesake instrument that provides the harmonic foundation for an orchestra, Contrabass provides a reliable foundation for distributed data — where multiple nodes achieve consensus to serve as one.

## Features

- **Log-driven architecture** — All mutations go through an append-only log before reaching the state machine (`state = fold(log)`)
- **Raft consensus** — Leader election, log replication, and automatic failover
- **Hierarchical data model** — `/database/table/key` structure (like a lightweight document store)
- **WAL persistence** — Crash recovery via Write-Ahead Log replay
- **Snapshot + log compaction** — Periodic snapshots, WAL truncation, fast recovery
- **MVCC** — Multi-version concurrency control with time-travel reads (`GET ?at=N`)
- **Conditional writes** — Optimistic concurrency control (`PUT ?if-version=N`, 409 on conflict)
- **Journal-driven transactions** — `BEGIN/READ/WRITE/COMMIT/ABORT` with snapshot isolation
- **Follower reads** — Any node serves reads (eventual consistency), `?consistency=strong` for leader reads
- **HTTP API** — Simple JSON REST interface
- **Embedded mode** — Use as a library (blog app example included)

## Quick Start

### Build

```bash
make build
```

### Run (Single Node)

```bash
# In-memory only
./bin/contrabass -port 8080

# With persistence (WAL)
./bin/contrabass -port 8080 -data ./data
```

### Run (3-Node Cluster)

Terminal 1:
```bash
./bin/contrabass -id 1 -port 9001 -peers "2:localhost:9002,3:localhost:9003"
```

Terminal 2:
```bash
./bin/contrabass -id 2 -port 9002 -peers "1:localhost:9001,3:localhost:9003"
```

Terminal 3:
```bash
./bin/contrabass -id 3 -port 9003 -peers "1:localhost:9001,2:localhost:9002"
```

### Run (Docker)

```bash
docker-compose up -d          # Start 3-node cluster
docker-compose logs -f        # Watch logs
docker-compose stop node1     # Simulate leader failure
docker-compose start node1    # Recover node
```

## API

All write operations go through the Raft log. Reads are served directly from the state machine.

### Databases

```bash
# Create database
curl -X POST localhost:8080/db/myapp

# List databases
curl localhost:8080/db

# Drop database
curl -X DELETE localhost:8080/db/myapp
```

### Tables

```bash
# Create table
curl -X POST localhost:8080/db/myapp/users

# List tables
curl localhost:8080/db/myapp

# Drop table
curl -X DELETE localhost:8080/db/myapp/users
```

### Documents

```bash
# Put document
curl -X PUT localhost:8080/db/myapp/users/1 \
  -H 'Content-Type: application/json' \
  -d '{"name": "Gyeongmin Go", "role": "builder"}'

# Get document
curl localhost:8080/db/myapp/users/1

# Delete document
curl -X DELETE localhost:8080/db/myapp/users/1

# List keys
curl localhost:8080/db/myapp/users
```

### Cluster Status

```bash
# Node status (role, term, log length)
curl localhost:8080/status

# View recent log entries (default: last 25)
curl localhost:8080/log

# View specific range
curl 'localhost:8080/log?limit=10'
curl 'localhost:8080/log?from=5&to=15'
```

## Architecture

```
Client (HTTP JSON)
       │
       ▼
┌─────────────┐
│  HTTP API   │  ← GET: read from state machine
│             │  ← PUT/POST/DELETE: propose to Raft
└──────┬──────┘
       ▼
┌─────────────┐
│  Raft Core  │  ← Leader: append + replicate + commit
│             │  ← Follower: receive + apply
└──────┬──────┘
       ▼
┌─────────────┐
│    State    │  ← Apply committed log entries
│   Machine   │  ← DB > Table > Document hierarchy
└──────┬──────┘
       ▼
┌─────────────┐
│  WAL/Meta   │  ← Persist log entries + Raft state
│  (Disk)     │  ← NDJSON format (human-readable)
└─────────────┘
```

## MVCC & Transactions

```bash
# Write a value (version tracked automatically)
curl -X PUT localhost:8080/db/bank/accounts/alice -d '{"balance":1000}'
# -> {"index":3,"ok":true,"result":{"put":"bank/accounts/alice","version":3}}

# Read with version info
curl localhost:8080/db/bank/accounts/alice
# -> {"value":{"balance":1000},"version":3,"created_at":3}

# Conditional write (OCC)
curl -X PUT 'localhost:8080/db/bank/accounts/alice?if-version=3' -d '{"balance":900}'
# -> success (version=4)

curl -X PUT 'localhost:8080/db/bank/accounts/alice?if-version=3' -d '{"balance":800}'
# -> 409 {"error":"version conflict: expected 3, actual 4"}

# Time-travel read (MVCC)
curl 'localhost:8080/db/bank/accounts/alice?at=3'
# -> {"value":{"balance":1000},"version":3}  (historical value!)

# Transaction session
curl -X POST localhost:8080/tx/begin
# -> {"tx_id":5,"read_version":4}

curl -X POST localhost:8080/tx/5/read -d '{"database":"bank","table":"accounts","key":"alice"}'
# -> {"value":{"balance":900},"version":4}  (snapshot read)

curl -X POST localhost:8080/tx/5/write -d '{"database":"bank","table":"accounts","key":"alice","value":{"balance":800}}'
# -> {"buffered":true,"tx_id":5,"writes":1}

curl -X POST localhost:8080/tx/5/commit
# -> {"ok":true,"tx_id":5,"applied":1}  (or 409 conflict if someone else modified alice)
```

## Testing

```bash
# Smoke test (single node)
make smoke

# Manual cluster test
make build

# 1. Start 3 nodes (in separate terminals)
./bin/contrabass -id 1 -port 9001 -peers "2:localhost:9002,3:localhost:9003"
./bin/contrabass -id 2 -port 9002 -peers "1:localhost:9001,3:localhost:9003"
./bin/contrabass -id 3 -port 9003 -peers "1:localhost:9001,2:localhost:9002"

# 2. Find leader
curl localhost:9001/status
curl localhost:9002/status
curl localhost:9003/status

# 3. Write to leader (e.g., node on port 9002)
curl -X POST localhost:9002/db/test
curl -X POST localhost:9002/db/test/items
curl -X PUT localhost:9002/db/test/items/1 -d '{"value": "hello"}'

# 4. Read from any node
curl localhost:9001/db/test/items/1
curl localhost:9003/db/test/items/1

# 5. Kill leader (Ctrl+C on that terminal)
# 6. Wait ~2 seconds, check new leader
curl localhost:9001/status
curl localhost:9003/status

# 7. Write to new leader — data continues to flow
```

## Persistence & Recovery

```bash
# Start with WAL enabled
./bin/contrabass -port 8080 -data ./mydata

# Write some data
curl -X POST localhost:8080/db/shop
curl -X POST localhost:8080/db/shop/products
curl -X PUT localhost:8080/db/shop/products/1 -d '{"name":"laptop","price":999}'

# Kill the process (simulate crash)
kill -9 $(pgrep contrabass)

# Restart — data survives
./bin/contrabass -port 8080 -data ./mydata
curl localhost:8080/db/shop/products/1
# -> {"name":"laptop","price":999}

# Inspect WAL (human-readable NDJSON)
cat ./mydata/wal.log
```

## Roadmap

- [x] Phase 1 — Log-driven single node with HTTP API
- [x] Phase 2 — Raft leader election + log replication + failover
- [x] Phase 3 — WAL persistence + crash recovery
- [x] Phase 4 — Snapshot + log compaction
- [x] Phase 5 — Per-row versioning + conditional writes (OCC)
- [x] Phase 6 — MVCC + journal-driven transactions
- [ ] Phase 7 — B+ Tree index (disk-based, range queries)
- [ ] Phase 8 — Page manager + buffer pool (disk-resident storage)
- [ ] Phase 9 — Schema + typed rows (CREATE TABLE)
- [ ] Phase 10 — SQL parser (SELECT, INSERT, UPDATE, DELETE, WHERE)
- [ ] Phase 11 — Query planner + executor (index scan, filter, sort, join)
- [ ] Phase 12 — Multi-Raft (per-table sharding)

## Also Available

- **Scala FP version** — Pure functional implementation (`scala/` directory, [PR #2](https://github.com/gkm2164/contrabass/pull/2))
- **Blog app** — Embedded contrabass powering a journal-based blog (`apps/blog/`)
- **Load test** — Throughput + correctness benchmarks (`bench/`)

## License

MIT
