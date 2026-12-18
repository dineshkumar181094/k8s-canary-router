// Package provider supplies routing weights without doing I/O on the admission path.
package provider

import (
	"fmt"
	"time"
)

// Snapshot is a point-in-time routing instruction. Unavailable providers return
// a zero weight, so failing to read the source never increases canary traffic.
type Snapshot struct {
	Weight    int
	Available bool
}

type Source interface {
	Current() Snapshot
}

type fixed int

func Fixed(percent int) (Source, error) {
	if percent < 0 || percent > 100 {
		return nil, fmt.Errorf("weight must be between 0 and 100")
	}
	return fixed(percent), nil
}

func (f fixed) Current() Snapshot {
	return Snapshot{Weight: int(f), Available: true}
}

type sample struct {
	Snapshot
	at time.Time
}
