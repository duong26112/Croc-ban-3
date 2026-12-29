package croc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v10/src/comm"
	"github.com/schollz/croc/v10/src/message"
	"github.com/schollz/croc/v10/src/scheduler"
	"github.com/schollz/croc/v10/src/tcp"
)

type lane struct {
	id            string
	conn          *comm.Comm
	rate          scheduler.Rate
	bytes, chunks int64
}
type relay struct {
	address string
	control *comm.Comm
	lanes   []*lane
}
type controlEvent struct {
	fatal error
	data  []byte
	err   error
}
type multiRelay struct {
	relays         []*relay
	sendMu         sync.Mutex
	active         bool
	sent, received uint64
	incoming       chan controlEvent
	readers        int
	stop           chan struct{}
	sinkMu         sync.Mutex
	sink           *fileSink
}

// ParsePeers validates the peer list both at the CLI and when received from a relay.
func ParsePeers(value string) ([]string, error) {
	peers := strings.Split(value, ",")
	if len(peers) > 4 {
		return nil, errors.New("too many relay peers")
	}
	seen := map[string]bool{}
	for i, addr := range peers {
		addr = strings.TrimSpace(addr)
		host, p, err := net.SplitHostPort(addr)
		port, e := strconv.Atoi(p)
		if err != nil || host == "" || strings.ContainsAny(host, " ;|\r\n\t") || e != nil || port < 1 || port > 65535 || seen[addr] {
			return nil, fmt.Errorf("invalid or duplicate relay peer %q (expected host:port)", addr)
		}
		peers[i] = addr
		seen[addr] = true
	}
	return peers, nil
}

func (c *Client) readBanner(banner string) {
	ports, raw, ok := strings.Cut(banner, ";peers=")
	c.Options.RelayPorts = strings.Split(ports, ",")
	if !ok {
		return
	}
	peers, err := ParsePeers(raw)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	m := &multiRelay{incoming: make(chan controlEvent, 16), stop: make(chan struct{})}
	m.relays = append(m.relays, &relay{address: c.Options.RelayAddress, control: c.conn[0]})
	for _, addr := range peers {
		m.relays = append(m.relays, &relay{address: addr})
	}
	c.multi = m
}

func (c *Client) joinRelay(addr, id string) *comm.Comm {
	conn, _, _, err := tcp.ConnectPeer(addr, c.Options.RelayPassword, c.Options.RoomName+"-"+id, 4*time.Second)
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		return nil
	}
	return conn
}

// Use stable room IDs, even when only one endpoint can reach a given port.
func (c *Client) connectRelays() {
	var wg sync.WaitGroup
	for i, r := range c.multi.relays {
		wg.Add(1)
		go func() {
			defer wg.Done()
			host, _, err := net.SplitHostPort(r.address)
			if err != nil {
				return
			}
			ports := c.Options.RelayPorts
			if i != 0 {
				control, banner, _, err := tcp.ConnectPeer(r.address, c.Options.RelayPassword, fmt.Sprintf("%s-control-%d", c.Options.RoomName, i), 4*time.Second)
				if err != nil {
					if control != nil {
						control.Close()
					}
					return
				}
				r.control = control
				raw, _, _ := strings.Cut(banner, ";")
				ports = strings.Split(raw, ",")
			}
			if c.Options.NoMultiplexing {
				ports = ports[:1]
			}
			for j, p := range ports[:min(15, len(ports))] {
				port, err := strconv.Atoi(p)
				if err != nil || port < 1 || port > 65535 {
					continue
				}
				l := &lane{id: fmt.Sprintf("data-%d-%d-%s", i, j, p)}
				r.lanes = append(r.lanes, l)
				wg.Add(1)
				go func() { defer wg.Done(); l.conn = c.joinRelay(net.JoinHostPort(host, p), l.id) }()
			}
		}()
	}
	wg.Wait()
}

func (c *Client) availableLanes() []byte {
	if c.multi == nil {
		return nil
	}
	var ids []string
	for _, r := range c.multi.relays {
		for _, l := range r.lanes {
			if l.conn != nil {
				ids = append(ids, l.id)
			}
		}
	}
	b, _ := json.Marshal(ids)
	return b
}

func (c *Client) activateRelays(raw []byte) error {
	m := c.multi
	var ids []string
	if err := json.Unmarshal(raw, &ids); err != nil {
		return fmt.Errorf("relay negotiation failed: %w", err)
	}
	common := map[string]bool{}
	for _, id := range ids {
		common[id] = true
	}
	total := 0
	for i, r := range m.relays {
		var lanes []*lane
		for _, l := range r.lanes {
			if l.conn == nil {
				continue
			}
			if !common[l.id] {
				l.conn.Close()
				continue
			}
			lanes = append(lanes, l)
		}
		r.lanes = lanes
		if len(lanes) == 0 && i != 0 {
			if r.control != nil {
				r.control.Close()
				r.control = nil
			}
			fmt.Fprintf(os.Stderr, "\nRelay %s unavailable, continuing without it.\n", r.address)
			continue
		}
		total += len(lanes)
		m.readers++
		go m.readControl(r.control)
	}
	if total == 0 {
		return errors.New("no common data lane")
	}
	m.sendMu.Lock()
	m.active = true
	m.sendMu.Unlock()
	return nil
}

func (m *multiRelay) close() {
	close(m.stop)
	for _, r := range m.relays {
		if r.control != nil {
			_ = r.control.Connection().Close()
		}
		for _, l := range r.lanes {
			if l.conn != nil {
				_ = l.conn.Connection().Close()
			}
		}
	}
	m.sinkMu.Lock()
	if m.sink != nil {
		m.sink.file.Close()
		m.sink = nil
	}
	m.sinkMu.Unlock()
}

func readFrame(conn *comm.Comm) ([]byte, error) {
	for {
		b, err := conn.Receive()
		if err != nil || !bytes.Equal(b, []byte{1}) {
			return b, err
		}
	}
}
func (m *multiRelay) readControl(conn *comm.Comm) {
	for {
		b, err := readFrame(conn)
		select {
		case m.incoming <- controlEvent{data: b, err: err}:
		case <-m.stop:
			return
		}
		if err != nil {
			return
		}
	}
}

func (c *Client) receiveControl() ([]byte, error) {
	m := c.multi
	if m == nil || !m.active {
		// A receiver can reach the room first and get a probe before PAKE.
		return readFrame(c.conn[0])
	}
	for m.readers > 0 {
		select {
		case <-c.stop.ctx.Done():
			return nil, c.ctxErr()
		case event := <-m.incoming:
			if event.fatal != nil {
				return nil, event.fatal
			}
			if event.err == nil {
				return event.data, nil
			}
			m.readers--
		}
	}
	return nil, errors.New("all relay control connections lost")
}

// TCP preserves order within each copy. Serialize writes so a surviving copy
// always contains every sequence, including messages sent during failover.
func (c *Client) sendControl(msg message.Message) error {
	m := c.multi
	if m == nil {
		return message.Send(c.conn[0], c.Key, msg)
	}
	m.sendMu.Lock()
	defer m.sendMu.Unlock()
	if !m.active {
		return message.Send(c.conn[0], c.Key, msg)
	}
	m.sent++
	msg.Seq = m.sent
	data, err := message.Encode(c.Key, msg)
	if err != nil {
		return err
	}
	ok := false
	for _, r := range m.relays {
		if r.control == nil {
			continue
		}
		conn := r.control.Connection()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := r.control.Send(data); err == nil {
			ok = true
		} else {
			_ = conn.Close()
		}
	}
	if !ok {
		return errors.New("all relay control writes failed")
	}
	return nil
}

func (m *multiRelay) report() {
	total := int64(0)
	for _, r := range m.relays {
		for _, l := range r.lanes {
			total += l.bytes
		}
	}
	fmt.Fprintf(os.Stderr, "\n%-25s %12s %9s %15s\n", "Relay", "MB", "Share", "Avg chunk KiB")
	for _, r := range m.relays {
		var n, k int64
		for _, l := range r.lanes {
			n += l.bytes
			k += l.chunks
		}
		fmt.Fprintf(os.Stderr, "%-25s %12.3f %8.2f%% %15.1f\n", r.address, float64(n)/1e6, 100*float64(n)/float64(max(total, 1)), float64(n)/1024/float64(max(k, 1)))
	}
}
