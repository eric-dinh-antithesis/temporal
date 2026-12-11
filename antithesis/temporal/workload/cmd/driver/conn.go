package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"net"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

const (
	maxInFlight = 16
	ruleTimeout = time.Second
)

type outcome struct {
	Outcome string          `json:"outcome"`
	Value   json.RawMessage `json:"value"`
	Error   string          `json:"error"`
}

// op is one request to a client. done is called exactly once, with the outcome
// or with lost=true when the client's connection closed first.
type op struct {
	id     int64
	client string
	method string
	params any
	sentAt time.Time
	done   func(o *op, res *outcome, lost bool)

	finished chan struct{}
	res      *outcome
	lost     bool
}

type callStatus int

const (
	notSent callStatus = iota
	pending
	finished
	lostConn
)

type conn struct {
	gen         int
	nc          net.Conn
	writeCh     chan []byte
	mu          sync.Mutex
	outstanding map[int64]*op
	closed      bool
}

type clientConn struct {
	name string
	addr string
	m    *model

	mu     sync.Mutex
	cur    *conn
	gen    int
	nextID int64
}

func newClientConn(name, addr string, m *model) *clientConn {
	cc := &clientConn{name: name, addr: addr, m: m}
	go cc.maintain()
	return cc
}

// maintain makes the connection and remakes it after it closes.
func (cc *clientConn) maintain() {
	var lastErr string
	for {
		d := net.Dialer{Timeout: 2 * time.Second}
		nc, err := d.Dial("tcp", cc.addr)
		if err != nil {
			if err.Error() != lastErr {
				log.Printf("client %s: connect: %v", cc.name, err)
				lastErr = err.Error()
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		lastErr = ""
		if tc, ok := nc.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		cc.mu.Lock()
		cc.gen++
		c := &conn{gen: cc.gen, nc: nc, writeCh: make(chan []byte, maxInFlight*2), outstanding: map[int64]*op{}}
		cc.cur = c
		cc.mu.Unlock()
		log.Printf("client %s: connected (generation %d)", cc.name, c.gen)
		go func() {
			for b := range c.writeCh {
				if _, err := nc.Write(b); err != nil {
					return
				}
			}
		}()
		cc.read(c)
		cc.mu.Lock()
		if cc.cur == c {
			cc.cur = nil
		}
		cc.mu.Unlock()
		c.mu.Lock()
		c.closed = true
		lostOps := c.outstanding
		c.outstanding = nil
		c.mu.Unlock()
		close(c.writeCh)
		log.Printf("client %s: connection closed (generation %d), %d operations lost", cc.name, c.gen, len(lostOps))
		cc.m.clientLost(cc.name, len(lostOps))
		for _, o := range lostOps {
			o.lost = true
			o.done(o, nil, true)
			close(o.finished)
		}
	}
}

func (cc *clientConn) read(c *conn) {
	sc := bufio.NewScanner(c.nc)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var resp struct {
			ID     *int64          `json:"id"`
			Result *outcome        `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil || resp.ID == nil {
			log.Printf("client %s: bad line %q", cc.name, sc.Text())
			continue
		}
		c.mu.Lock()
		o := c.outstanding[*resp.ID]
		delete(c.outstanding, *resp.ID)
		c.mu.Unlock()
		if o == nil {
			continue
		}
		if resp.Result == nil {
			assert.Unreachable("a client can't run a request", map[string]any{
				"client": cc.name, "method": o.method, "error": string(resp.Error),
			})
			o.lost = true
			o.done(o, nil, true)
		} else {
			o.res = resp.Result
			o.done(o, resp.Result, false)
		}
		close(o.finished)
	}
	_ = c.nc.Close()
}

// call sends an operation and waits up to wait for its outcome. The op's done
// callback runs however late the outcome arrives, unless the op is not sent.
func (cc *clientConn) call(method string, params any, wait time.Duration, done func(o *op, res *outcome, lost bool)) (callStatus, *op) {
	cc.mu.Lock()
	c := cc.cur
	cc.nextID++
	id := cc.nextID
	cc.mu.Unlock()
	if c == nil {
		return notSent, nil
	}
	o := &op{id: id, client: cc.name, method: method, params: params, sentAt: time.Now(), done: done, finished: make(chan struct{})}
	b, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		log.Fatalf("marshal request: %v", err)
	}
	b = append(b, '\n')
	c.mu.Lock()
	if c.closed || len(c.outstanding) >= maxInFlight {
		c.mu.Unlock()
		return notSent, nil
	}
	c.outstanding[id] = o
	// The channel never fills: it holds at most maxInFlight lines.
	c.writeCh <- b
	c.mu.Unlock()
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-o.finished:
		if o.lost {
			return lostConn, o
		}
		return finished, o
	case <-t.C:
		return pending, o
	}
}

// callSync waits for the outcome until ctx ends.
func (cc *clientConn) callSync(ctx context.Context, method string, params any, done func(o *op, res *outcome, lost bool)) (callStatus, *op) {
	st, o := cc.call(method, params, 0, done)
	if st != pending {
		return st, o
	}
	select {
	case <-o.finished:
		if o.lost {
			return lostConn, o
		}
		return finished, o
	case <-ctx.Done():
		return pending, o
	}
}

// outstanding returns the number of operations waiting for an answer and the
// age of the oldest.
func (cc *clientConn) outstanding() (int, time.Duration) {
	cc.mu.Lock()
	c := cc.cur
	cc.mu.Unlock()
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var oldest time.Duration
	for _, o := range c.outstanding {
		if age := time.Since(o.sentAt); age > oldest {
			oldest = age
		}
	}
	return len(c.outstanding), oldest
}

// health asks the client whether its worker runs, waiting up to wait.
func (cc *clientConn) health(wait time.Duration) (answered, worker bool) {
	st, o := cc.call("health", map[string]any{}, wait, func(*op, *outcome, bool) {})
	if st != finished || o.res == nil || o.res.Outcome != "ok" {
		return false, false
	}
	var v struct {
		Worker bool `json:"worker"`
	}
	_ = json.Unmarshal(o.res.Value, &v)
	return true, v.Worker
}
