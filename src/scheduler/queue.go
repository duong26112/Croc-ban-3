// Package scheduler divides a file into aligned, variable-length transfers.
package scheduler

import (
	"errors"
	"sync"
	"time"
)

const (
	Block = 32 << 10
	Max   = 2 << 20
)

type Chunk struct {
	File   uint32
	Offset int64
	Size   int
}

type span struct{ start, end int64 }

// Queue tracks unassigned ranges and at most one unacknowledged chunk per lane.
// A lane waits at the tail of the file so it can take over a failed peer's work.
type Queue struct {
	cond    *sync.Cond
	file    uint32
	pending []span
	busy    map[int]Chunk
	failed  map[int]bool
}

func New(file uint32, size int64, missing []int64) (*Queue, error) {
	q := &Queue{cond: sync.NewCond(&sync.Mutex{}), file: file, busy: make(map[int]Chunk), failed: make(map[int]bool)}
	if size < 0 {
		return nil, errors.New("negative file size")
	}
	if len(missing) == 0 && size > 0 {
		q.pending = []span{{0, size}}
	}
	for _, off := range missing {
		n := len(q.pending)
		if off < 0 || off >= size || off%Block != 0 || n > 0 && off < q.pending[n-1].end {
			return nil, errors.New("invalid missing block")
		}
		end := off + min(int64(Block), size-off)
		if n > 0 && off == q.pending[n-1].end {
			q.pending[n-1].end = end
		} else {
			q.pending = append(q.pending, span{off, end})
		}
	}
	return q, nil
}

func (q *Queue) Next(lane, limit int) (Chunk, bool) {
	q.cond.L.Lock()
	defer q.cond.L.Unlock()
	if _, outstanding := q.busy[lane]; outstanding {
		return Chunk{}, false
	}
	for len(q.pending) == 0 && len(q.busy) > 0 && !q.failed[lane] {
		q.cond.Wait()
	}
	if q.failed[lane] || len(q.pending) == 0 {
		return Chunk{}, false
	}
	s := &q.pending[0]
	limit = min(Max, max(Block, limit/Block*Block))
	c := Chunk{q.file, s.start, int(min(int64(limit), s.end-s.start))}
	s.start += int64(c.Size)
	if s.start == s.end {
		q.pending = q.pending[1:]
	}
	q.busy[lane] = c
	return c, true
}

func (q *Queue) Ack(lane int, c Chunk) bool {
	q.cond.L.Lock()
	defer q.cond.L.Unlock()
	if job, ok := q.busy[lane]; !ok || job != c {
		return false
	}
	delete(q.busy, lane)
	q.cond.Broadcast()
	return true
}

func (q *Queue) LaneDown(lane int) {
	q.cond.L.Lock()
	defer q.cond.L.Unlock()
	q.failed[lane] = true
	if c, ok := q.busy[lane]; ok {
		q.pending = append(q.pending, span{c.Offset, c.Offset + int64(c.Size)})
		delete(q.busy, lane)
	}
	q.cond.Broadcast()
}

func (q *Queue) Done() bool {
	q.cond.L.Lock()
	defer q.cond.L.Unlock()
	return len(q.pending) == 0 && len(q.busy) == 0
}

// Rate is private to one worker. Target about 120 ms of work, with bounded growth.
type Rate float64

func (r *Rate) Observe(n int, d time.Duration) {
	if d <= 0 {
		return
	}
	sample := Rate(float64(n) / d.Seconds())
	if *r == 0 {
		*r = sample
	} else {
		*r = 0.7*(*r) + 0.3*sample
	}
}

func (r Rate) Limit() int {
	if r == 0 {
		return 4 * Block
	}
	return max(Block, int(min(float64(Max), float64(r)*0.12))/Block*Block)
}
