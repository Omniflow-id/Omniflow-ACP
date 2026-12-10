package adapters

import (
	"context"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

const (
	maxStderrBytes      = 64 * 1024
	maxClosedSessionIDs = 256
)

// terminalSendTimeout bounds delivery of a terminal event when a consumer has
// abandoned the channel so goroutines, child processes, and cleanup hooks exit.
var terminalSendTimeout = 500 * time.Millisecond

func sendEvent(ctx context.Context, ch chan<- acp.Event, ev acp.Event) bool {
	if ctx == nil {
		ch <- ev
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func sendTerminalEvent(ctx context.Context, ch chan<- acp.Event, ev acp.Event) bool {
	if ctx != nil && ctx.Err() == nil {
		select {
		case ch <- ev:
			return true
		case <-ctx.Done():
			// Fall through to bounded delivery so callers draining after
			// cancellation still receive the terminal event.
		}
	}
	select {
	case ch <- ev:
		return true
	default:
	}
	timer := time.NewTimer(terminalSendTimeout)
	defer timer.Stop()
	select {
	case ch <- ev:
		return true
	case <-timer.C:
		return false
	}
}

// boundedBuffer is a thread-safe io.Writer that retains only the last max bytes.
type boundedBuffer struct {
	mu   sync.Mutex
	max  int
	buf  []byte
	head int
	full bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n := len(p)
	if n == 0 {
		return 0, nil
	}
	max := b.max
	if max <= 0 {
		max = maxStderrBytes
	}
	if n >= max {
		if len(b.buf) < max {
			b.buf = make([]byte, max)
		}
		copy(b.buf, p[n-max:])
		b.head = 0
		b.full = true
		return n, nil
	}
	if !b.full {
		if len(b.buf)+n <= max {
			b.buf = append(b.buf, p...)
			if len(b.buf) == max {
				b.head = 0
				b.full = true
			}
			return n, nil
		}
		ring := make([]byte, max)
		keep := max - n
		copy(ring, b.buf[len(b.buf)-keep:])
		copy(ring[keep:], p)
		b.buf = ring
		b.head = 0
		b.full = true
		return n, nil
	}
	first := copy(b.buf[b.head:], p)
	if first < n {
		copy(b.buf, p[first:])
	}
	b.head = (b.head + n) % max
	return n, nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.full || b.head == 0 {
		return string(b.buf)
	}
	out := make([]byte, len(b.buf))
	n := copy(out, b.buf[b.head:])
	copy(out[n:], b.buf[:b.head])
	return string(out)
}

// closedSessionSet remembers up to max recently closed session IDs in FIFO order
// so heavy session structs can be freed immediately on CloseSession while keeping
// ErrSessionClosed semantics.
type closedSessionSet struct {
	max   int
	slots map[string]int
	order []string
	head  int
}

func (c *closedSessionSet) add(id string) {
	if id == "" {
		return
	}
	max := c.max
	if max <= 0 {
		max = maxClosedSessionIDs
	}
	if c.slots == nil {
		c.slots = make(map[string]int)
	}
	if _, exists := c.slots[id]; exists {
		return
	}
	var idx int
	if len(c.order) < max {
		idx = len(c.order)
		c.order = append(c.order, id)
	} else {
		idx = c.head
		if evict := c.order[idx]; evict != "" {
			delete(c.slots, evict)
		}
		c.order[idx] = id
		c.head = (c.head + 1) % max
	}
	c.slots[id] = idx
}

func (c *closedSessionSet) has(id string) bool {
	if c.slots == nil {
		return false
	}
	_, ok := c.slots[id]
	return ok
}

func (c *closedSessionSet) remove(id string) {
	if c.slots == nil {
		return
	}
	if idx, ok := c.slots[id]; ok {
		c.order[idx] = ""
		delete(c.slots, id)
	}
}
