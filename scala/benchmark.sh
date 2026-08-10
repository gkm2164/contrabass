#!/bin/bash
# Benchmark: Scala FP contrabass server
# Comparable to Go version's loadtest

HOST="localhost:8080"
CONCURRENT=10

echo "=== Contrabass Scala FP Benchmark ==="
echo "Server: $HOST"
echo ""

# Setup
echo "--- Setup ---"
curl -s -X POST "$HOST/db/bench" > /dev/null
curl -s -X POST "$HOST/db/bench/items" > /dev/null
echo "Created db/bench/items"

# Seed
echo ""
echo "--- Seeding 100 documents ---"
for i in $(seq 0 99); do
  curl -s -X PUT -H "Content-Type: application/json" -d "{\"id\":$i,\"data\":\"value-$i\"}" "$HOST/db/bench/items/item-$i" > /dev/null
done
echo "Seeded 100 docs"

# Test 1: Sequential write throughput
echo ""
echo "=== Test 1: Sequential Writes (1000) ==="
START=$(date +%s%N)
for i in $(seq 0 999); do
  curl -s -X PUT -H "Content-Type: application/json" -d "{\"i\":$i}" "$HOST/db/bench/items/seq-$i" > /dev/null
done
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
RPS=$(( 1000 * 1000 / ELAPSED ))
echo "  1000 writes in ${ELAPSED}ms = ${RPS} write/s"

# Test 2: Sequential read throughput
echo ""
echo "=== Test 2: Sequential Reads (1000) ==="
START=$(date +%s%N)
for i in $(seq 0 999); do
  curl -s "$HOST/db/bench/items/item-$((i % 100))" > /dev/null
done
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
RPS=$(( 1000 * 1000 / ELAPSED ))
echo "  1000 reads in ${ELAPSED}ms = ${RPS} read/s"

# Test 3: Concurrent writes (using background jobs)
echo ""
echo "=== Test 3: Concurrent Writes (500, ${CONCURRENT} parallel) ==="
START=$(date +%s%N)
for i in $(seq 0 499); do
  curl -s -X PUT -H "Content-Type: application/json" -d "{\"i\":$i}" "$HOST/db/bench/items/conc-$i" > /dev/null &
  if (( (i+1) % CONCURRENT == 0 )); then wait; fi
done
wait
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
RPS=$(( 500 * 1000 / ELAPSED ))
echo "  500 writes (${CONCURRENT} parallel) in ${ELAPSED}ms = ${RPS} write/s"

# Test 4: Concurrent reads
echo ""
echo "=== Test 4: Concurrent Reads (500, ${CONCURRENT} parallel) ==="
START=$(date +%s%N)
for i in $(seq 0 499); do
  curl -s "$HOST/db/bench/items/item-$((i % 100))" > /dev/null &
  if (( (i+1) % CONCURRENT == 0 )); then wait; fi
done
wait
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
RPS=$(( 500 * 1000 / ELAPSED ))
echo "  500 reads (${CONCURRENT} parallel) in ${ELAPSED}ms = ${RPS} read/s"

# Test 5: Mixed workload
echo ""
echo "=== Test 5: Mixed (90% read, 10% write, 500 total, ${CONCURRENT} parallel) ==="
START=$(date +%s%N)
for i in $(seq 0 499); do
  if (( i % 10 == 0 )); then
    curl -s -X PUT -H "Content-Type: application/json" -d "{\"i\":$i}" "$HOST/db/bench/items/mix-$i" > /dev/null &
  else
    curl -s "$HOST/db/bench/items/item-$((i % 100))" > /dev/null &
  fi
  if (( (i+1) % CONCURRENT == 0 )); then wait; fi
done
wait
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
RPS=$(( 500 * 1000 / ELAPSED ))
echo "  500 ops (${CONCURRENT} parallel) in ${ELAPSED}ms = ${RPS} ops/s"

# Final status
echo ""
echo "=== Final Status ==="
curl -s "$HOST/status" | python3 -m json.tool
echo ""
echo "=== Journal size ==="
curl -s "$HOST/journal" | python3 -c "import sys,json; j=json.load(sys.stdin); print(f'  {len(j)} entries')"
