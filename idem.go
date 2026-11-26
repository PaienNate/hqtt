package hqtt

import (
	"sync"
	"time"
)

// defaultIdemEntries caps how many settled exchanges are remembered.
const defaultIdemEntries = 4096

// idemCache makes a duplicate delivery of one request produce one execution.
//
// QoS 1 is at-least-once, so the broker may hand the same request over twice —
// and the second copy often arrives while the first is still running. A plain
// response cache cannot help there, because there is nothing to answer with
// yet; in-flight calls are therefore coalesced, and the result is cached for a
// short while afterwards so a retransmit that lands later is answered instead of
// re-executed.
//
// Eviction is amortised. Scanning the whole map on every completed exchange is
// O(n) per request and, with a TTL long enough to accumulate entries, degenerates
// into O(n²): the first version of this spent 38% of a benchmark's CPU inside
// eviction alone. Settled IDs are instead appended to a queue in completion
// order, so both expiry and the size cap retire the oldest entry for O(1).
type idemCache struct {
	ttl time.Duration
	max int
	now func() time.Time

	mu        sync.Mutex
	m         map[string]*idemEntry
	q         []string // settled IDs, oldest first
	lastSweep time.Time
}

type idemEntry struct {
	done chan struct{}
	data []byte
	err  error
	at   time.Time
}

// newIdemCache returns a cache remembering results for ttl. A ttl of zero or less
// disables the result cache while keeping in-flight coalescing.
func newIdemCache(ttl time.Duration, max int) *idemCache {
	if max <= 0 {
		max = defaultIdemEntries
	}
	return &idemCache{ttl: ttl, max: max, now: time.Now, m: make(map[string]*idemEntry)}
}

// Do runs fn once per id. Concurrent and later calls for the same id wait for,
// or read back, the result of that single execution.
func (c *idemCache) Do(id string, fn func() ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if e, ok := c.m[id]; ok {
		c.mu.Unlock()
		<-e.done
		return e.data, e.err
	}
	e := &idemEntry{done: make(chan struct{})}
	c.m[id] = e
	c.mu.Unlock()

	e.data, e.err = fn()

	c.mu.Lock()
	e.at = c.now()
	close(e.done)
	if c.ttl <= 0 {
		delete(c.m, id)
	} else {
		c.q = append(c.q, id)
		c.evictLocked()
	}
	c.mu.Unlock()

	return e.data, e.err
}

// len reports how many entries the cache holds, which tests use to check that
// results are actually forgotten.
func (c *idemCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

// evictLocked retires expired entries from the front of the settle queue, and
// keeps retiring while the cache is over its size cap. In-flight entries are
// never in the queue, so a duplicate waiting on one cannot be evicted.
func (c *idemCache) evictLocked() {
	overCap := len(c.m) > c.max
	if !overCap && c.now().Sub(c.lastSweep) < c.sweepInterval() {
		return
	}

	now := c.now()
	c.lastSweep = now
	for len(c.q) > 0 {
		id := c.q[0]
		e, ok := c.m[id]
		switch {
		case !ok:
			// Already gone; drop the stale queue slot.
		case now.Sub(e.at) > c.ttl:
			delete(c.m, id)
		case len(c.m) > c.max:
			delete(c.m, id)
		default:
			return
		}
		c.q = c.q[1:]
	}
}

// sweepInterval spaces out expiry sweeps so that a steady stream of exchanges
// does not pay for one per call. It is short enough that an expired entry is
// forgotten well before it could matter.
func (c *idemCache) sweepInterval() time.Duration {
	d := c.ttl / 4
	if d < 100*time.Millisecond {
		d = 100 * time.Millisecond
	}
	if d > 10*time.Second {
		d = 10 * time.Second
	}
	return d
}
