package croc

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/schollz/croc/v10/src/scheduler"
	"github.com/schollz/progressbar/v3"
)

type fileSink struct {
	file            *os.File
	index           uint32
	size, remaining int64
	seen            map[int64]bool
	requested       map[int64]bool
	bar             *progressbar.ProgressBar
}

// Track base blocks, not packets: a retry can be split into smaller pieces.
func (s *fileSink) write(job scheduler.Chunk, data []byte) error {
	if job.File != s.index || job.Offset < 0 || job.Offset%scheduler.Block != 0 || job.Size != len(data) ||
		job.Size < 1 || int64(job.Size) > s.size-job.Offset ||
		(job.Size%scheduler.Block != 0 && job.Offset+int64(job.Size) != s.size) {
		return errors.New("out-of-range relay chunk")
	}
	for i := 0; i < len(data); i += scheduler.Block {
		off := job.Offset + int64(i)
		if s.requested != nil && !s.requested[off] {
			return errors.New("unrequested block")
		}
		if s.seen[off] {
			continue
		}
		part := data[i:min(i+scheduler.Block, len(data))]
		if _, err := s.file.WriteAt(part, off); err != nil {
			return err
		}
		s.seen[off] = true
		s.remaining -= int64(len(part))
		if s.bar != nil {
			s.bar.Add(len(part))
		}
	}
	return nil
}

func (c *Client) prepareSink() {
	m := c.multi
	index := c.FilesToTransferCurrentNum
	size := c.FilesToTransfer[index].Size
	s := &fileSink{file: c.CurrentFile, index: uint32(index), size: size, remaining: size, seen: map[int64]bool{}, bar: c.bar}
	if len(c.CurrentFileChunks) > 0 {
		s.requested = map[int64]bool{}
		s.remaining = 0
		for _, off := range c.CurrentFileChunks {
			s.requested[off] = true
			s.remaining += min(int64(scheduler.Block), size-off)
		}
	}
	m.sinkMu.Lock()
	m.sink = s
	m.sinkMu.Unlock()
}

func (c *Client) startReaders() {
	for _, r := range c.multi.relays {
		for _, l := range r.lanes {
			go c.receiveLane(l, !c.Options.NoCompress)
		}
	}
}

func (c *Client) receiveLane(l *lane, compressed bool) {
	m := c.multi
	defer l.conn.Connection().Close()
	for {
		b, err := readFrame(l.conn)
		if err != nil {
			return
		}
		job, data, err := scheduler.Unpack(c.Key, scheduler.Data, b, compressed)
		if err != nil {
			return
		}
		m.sinkMu.Lock()
		if m.sink == nil || job.File < m.sink.index {
			m.sinkMu.Unlock()
			continue
		}
		err = m.sink.write(job, data)
		m.sinkMu.Unlock()
		if err != nil {
			select {
			case m.incoming <- controlEvent{fatal: err}:
			case <-m.stop:
			}
			return
		}
		ack, err := scheduler.Pack(c.Key, scheduler.Ack, job, nil, false)
		if err != nil {
			return
		}
		_ = l.conn.Connection().SetWriteDeadline(time.Now().Add(15 * time.Second))
		if l.conn.Send(ack) != nil {
			return
		}
	}
}

// The sender issues CloseRecipient only after every chunk was acknowledged.
// Thus a lost final ACK can be retried before the receiver closes the file.
func (c *Client) finishSink() error {
	m := c.multi
	m.sinkMu.Lock()
	s := m.sink
	m.sink = nil
	m.sinkMu.Unlock()
	if s == nil {
		return errors.New("no active relay file")
	}
	c.CurrentFileIsClosed = true
	if err := s.file.Close(); err != nil {
		return err
	}
	if s.remaining != 0 {
		return fmt.Errorf("incomplete file: %d bytes missing", s.remaining)
	}
	info := c.FilesToTransfer[s.index]
	sum, err := c.stop.hash(s.file.Name(), c.Options.HashAlgorithm)
	if err != nil {
		return err
	}
	if !bytes.Equal(sum, info.Hash) {
		return fmt.Errorf("hash mismatch: %s", info.Name)
	}
	c.FilesHasFinished[int(s.index)] = struct{}{}
	if !info.ModTime.IsZero() {
		_ = os.Chtimes(s.file.Name(), info.ModTime, info.ModTime)
	}
	if c.Options.Stdout || c.Options.SendingText {
		b, err := os.ReadFile(s.file.Name())
		if err != nil {
			return err
		}
		fmt.Print(string(b))
	}
	return nil
}

func (c *Client) exchange(l *lane, job scheduler.Chunk) error {
	data := make([]byte, job.Size)
	if _, err := c.fread.ReadAt(data, job.Offset); err != nil {
		return err
	}
	wire, err := scheduler.Pack(c.Key, scheduler.Data, job, data, !c.Options.NoCompress)
	if err != nil {
		return err
	}
	if c.limiter != nil {
		for n := job.Size; n > 0; {
			take := min(n, c.limiter.Burst())
			if err := c.limiter.WaitN(c.stop.ctx, take); err != nil {
				return err
			}
			n -= take
		}
	}
	// Comm.Receive resets deadlines internally. Closing the socket also bounds
	// an incomplete header or a write blocked by a non-responsive relay.
	socket := l.conn.Connection()
	timer := time.AfterFunc(15*time.Second, func() { _ = socket.Close() })
	defer timer.Stop()
	start := time.Now()
	if err := l.conn.Send(wire); err != nil {
		return err
	}
	reply, err := readFrame(l.conn)
	if err != nil {
		return err
	}
	ack, _, err := scheduler.Unpack(c.Key, scheduler.Ack, reply, false)
	if err != nil {
		return err
	}
	if ack != job {
		return errors.New("unexpected ACK")
	}
	l.rate.Observe(job.Size, time.Since(start))
	return nil
}

func (c *Client) sendRelayedFile() error {
	defer c.fread.Close()
	i := c.FilesToTransferCurrentNum
	q, err := scheduler.New(uint32(i), c.FilesToTransfer[i].Size, c.CurrentFileChunks)
	if err != nil {
		return err
	}
	var workers sync.WaitGroup
	id := 0
	for _, r := range c.multi.relays {
		for _, l := range r.lanes {
			if l.conn == nil {
				continue
			}
			id++
			workers.Add(1)
			go func(id int) {
				defer workers.Done()
				for {
					limit := l.rate.Limit()
					if c.limiter != nil {
						limit = min(limit, max(scheduler.Block, int(c.limiter.Limit())/8))
					}
					job, ok := q.Next(id, limit)
					if !ok {
						return
					}
					if err := c.exchange(l, job); err != nil {
						q.LaneDown(id)
						_ = l.conn.Connection().Close()
						l.conn = nil
						fmt.Fprintf(os.Stderr, "\nRelay %s lane %d down, requeuing %d bytes (%v)\n", r.address, id, job.Size, err)
						return
					}
					q.Ack(id, job)
					l.bytes += int64(job.Size)
					l.chunks++
					c.bar.Add(job.Size)
				}
			}(id)
		}
	}
	workers.Wait()
	if !q.Done() {
		return errors.New("all data lanes lost before completion")
	}
	return nil
}

func (c *Client) validateRequest(req RemoteFileRequest) error {
	i := req.FilesToTransferCurrentNum
	if !c.Options.IsSender || i < 0 || i >= len(c.FilesToTransfer) {
		return errors.New("invalid file index")
	}
	size := c.FilesToTransfer[i].Size
	ranges := req.CurrentFileChunkRanges
	if len(ranges) == 0 {
		return nil
	}
	if len(ranges) < 3 || len(ranges)%2 == 0 || ranges[0] != scheduler.Block {
		return errors.New("invalid resume ranges")
	}
	var prev int64
	for j := 1; j < len(ranges); j += 2 {
		start, count := ranges[j], ranges[j+1]
		if start < prev || start >= size || start%scheduler.Block != 0 || count < 1 || count > 1+(size-1-start)/scheduler.Block {
			return errors.New("invalid resume range")
		}
		prev = start + count*scheduler.Block
	}
	return nil
}
