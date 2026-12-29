package scheduler

import (
	"bytes"
	"testing"
	"time"
)

func TestRetryTail(t *testing.T) {
	q, _ := New(7, Block*3, nil)
	first, _ := q.Next(1, Block)
	tail, _ := q.Next(2, Max)
	if !q.Ack(1, first) || q.Ack(1, first) || q.Done() {
		t.Fatal("incorrect ACK tracking")
	}
	next := make(chan Chunk, 1)
	go func() { job, _ := q.Next(1, Max); next <- job }()
	q.LaneDown(2)
	select {
	case job := <-next:
		if job != tail || q.Ack(2, tail) || !q.Ack(1, job) || !q.Done() {
			t.Fatal("retry failed")
		}
	case <-time.After(time.Second):
		t.Fatal("idle lane was not awakened")
	}
}
func TestResumeAndFailure(t *testing.T) {
	q, _ := New(2, 4*Block+3, []int64{0, Block, 4 * Block})
	q.LaneDown(3)
	if _, ok := q.Next(3, Max); ok {
		t.Fatal("failed lane reused")
	}
	a, _ := q.Next(1, Max)
	b, _ := q.Next(2, Max)
	if a.Size != 2*Block || b.Size != 3 || b.Offset != 4*Block {
		t.Fatal(a, b)
	}
	q.LaneDown(1)
	q.LaneDown(2)
	if q.Done() {
		t.Fatal("lost data marked complete")
	}
	if _, err := New(1, 4, []int64{2}); err == nil {
		t.Fatal("accepted misaligned offset")
	}
}
func TestSpeed(t *testing.T) {
	var slow, fast Rate
	slow.Observe(Block, time.Second)
	fast.Observe(Block, time.Millisecond)
	if slow.Limit() != Block || fast.Limit() != Max {
		t.Fatal("speed limits")
	}
	for range 20 {
		fast.Observe(Block, time.Second)
	}
	if fast.Limit() >= Max || fast.Limit()%Block != 0 {
		t.Fatal("not adaptive")
	}
}
func TestFrames(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	job := Chunk{File: 3, Offset: 1 << 34, Size: 123}
	for _, kind := range []byte{Data, Ack} {
		for _, compressed := range []bool{true, false} {
			var data []byte
			if kind == Data {
				data = bytes.Repeat([]byte{88}, job.Size)
			}
			wire, err := Pack(key, kind, job, data, compressed)
			if err != nil {
				t.Fatal(err)
			}
			got, payload, err := Unpack(key, kind, wire, compressed)
			if err != nil || got != job || !bytes.Equal(payload, data) {
				t.Fatal(got, err)
			}
			if _, _, err := Unpack(key, kind, wire[:len(wire)-1], compressed); err == nil {
				t.Fatal("accepted truncated frame")
			}
		}
	}
}
