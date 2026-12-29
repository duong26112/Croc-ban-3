package croc

import (
	"bytes"
	"github.com/schollz/croc/v10/src/comm"
	"net"
	"os"
	"testing"

	"github.com/schollz/croc/v10/src/scheduler"
)

func TestRelayDuplicate(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "partial")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const n = scheduler.Block + 3
	s := fileSink{file: f, index: 4, size: n, remaining: n, seen: map[int64]bool{}}
	b := bytes.Repeat([]byte{7}, n)
	job := scheduler.Chunk{File: 4, Size: n}
	if err := s.write(job, b); err != nil {
		t.Fatal(err)
	}
	job.Size = scheduler.Block
	if err := s.write(job, make([]byte, job.Size)); err != nil {
		t.Fatal(err)
	}
	if s.remaining != 0 {
		t.Fatal("duplicate counted twice")
	}
	got, err := os.ReadFile(f.Name())
	if err != nil || !bytes.Equal(got, b) {
		t.Fatal("duplicate overwrote file")
	}
	job.File = 3
	if s.write(job, b[:job.Size]) == nil {
		t.Fatal("wrong file")
	}
}
func TestRelayProbeBeforeHandshake(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &Client{conn: []*comm.Comm{comm.New(a)}}
	remote := comm.New(b)
	go func() { remote.Send([]byte{1}); remote.Send([]byte("hello")) }()
	frame, err := c.receiveControl()
	if err != nil || string(frame) != "hello" {
		t.Fatal(frame, err)
	}
}

func TestRelayPeers(t *testing.T) {
	for _, bad := range []string{"", ":0", "host:70000", "missing", "a:1,a:1"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Fatal(bad)
		}
	}
	if _, err := ParsePeers("localhost:9109,[::1]:9209"); err != nil {
		t.Fatal(err)
	}
	c := new(Client)
	c.readBanner("9010,9011")
	if c.multi != nil || len(c.Options.RelayPorts) != 2 {
		t.Fatal("legacy banner")
	}
}
