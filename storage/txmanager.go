package storage

import (
	"math"
	"sync"
)

// TxManager tracks active transaction read versions for GC watermark calculation.
// Transaction state itself lives in StateMachine.PendingTxs (journal-driven).
type TxManager struct {
	mu             sync.Mutex
	activeVersions map[uint64]uint64 // txID -> read_version
}

// NewTxManager creates a new transaction manager.
func NewTxManager() *TxManager {
	return &TxManager{
		activeVersions: make(map[uint64]uint64),
	}
}

// Register tracks a transaction's read version for watermark calculation.
func (tm *TxManager) Register(txID uint64, readVersion uint64) {
	tm.mu.Lock()
	tm.activeVersions[txID] = readVersion
	tm.mu.Unlock()
}

// Unregister removes a transaction from watermark tracking.
func (tm *TxManager) Unregister(txID uint64) {
	tm.mu.Lock()
	delete(tm.activeVersions, txID)
	tm.mu.Unlock()
}

// Watermark returns the minimum read_version across all active transactions.
// Versions below this are safe to garbage collect.
func (tm *TxManager) Watermark() uint64 {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if len(tm.activeVersions) == 0 {
		return math.MaxUint64
	}
	min := uint64(math.MaxUint64)
	for _, v := range tm.activeVersions {
		if v < min {
			min = v
		}
	}
	return min
}

// ActiveCount returns the number of active transactions.
func (tm *TxManager) ActiveCount() int {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return len(tm.activeVersions)
}

// parseReadKey splits "db/table/key" into components.
func parseReadKey(rkey string) (string, string, string) {
	first := -1
	second := -1
	for i, c := range rkey {
		if c == '/' {
			if first == -1 {
				first = i
			} else {
				second = i
				break
			}
		}
	}
	if first == -1 || second == -1 {
		return rkey, "", ""
	}
	return rkey[:first], rkey[first+1 : second], rkey[second+1:]
}
