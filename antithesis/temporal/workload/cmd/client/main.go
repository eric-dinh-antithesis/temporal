// Client runs the Temporal Go SDK in a faulted container: a worker that runs
// the probe workflow and activity, and a JSON-RPC server (one JSON object per
// line on TCP) through which the driver starts, signals, cancels and
// terminates workflows with the real client library.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"temporal-antithesis/workload/probe"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type result struct {
	Outcome string `json:"outcome"`
	Value   any    `json:"value,omitempty"`
	Error   string `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      int64     `json:"id"`
	Result  *result   `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type app struct {
	hostPort string

	mu sync.Mutex
	c  client.Client

	workerRunning atomic.Bool
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	a := &app{hostPort: envOr("TEMPORAL_ADDRESS", "dns:///frontend:7233")}
	port := envOr("CLIENT_PORT", "7000")

	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("client listening on :%s, temporal at %s", port, a.hostPort)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		s := <-sigs
		log.Printf("exiting on %v", s)
		os.Exit(0)
	}()

	go a.runWorker()

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		go a.serve(conn)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// getClient dials the Temporal client on first use and keeps it for the
// process's life, as an application would.
func (a *app) getClient() (client.Client, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c != nil {
		return a.c, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{
		HostPort:  a.hostPort,
		Namespace: probe.Namespace,
		Logger:    tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))),
	})
	if err != nil {
		return nil, err
	}
	a.c = c
	return c, nil
}

func (a *app) runWorker() {
	var lastErr string
	for {
		c, err := a.getClient()
		if err == nil {
			w := worker.New(c, probe.TaskQueue, worker.Options{})
			w.RegisterWorkflowWithOptions(probe.Workflow, workflow.RegisterOptions{Name: probe.WorkflowName})
			w.RegisterActivityWithOptions(probe.Activity, activity.RegisterOptions{Name: probe.ActivityName})
			if err = w.Start(); err == nil {
				log.Printf("worker started")
				a.workerRunning.Store(true)
				return
			}
		}
		if err.Error() != lastErr {
			log.Printf("worker not started yet: %v", err)
			lastErr = err.Error()
		}
		time.Sleep(time.Second)
	}
}

func (a *app) serve(conn net.Conn) {
	defer conn.Close()
	var wmu sync.Mutex
	write := func(r response) {
		r.JSONRPC = "2.0"
		b, err := json.Marshal(r)
		if err != nil {
			b, _ = json.Marshal(response{JSONRPC: "2.0", ID: r.ID, Error: &rpcError{Code: -32603, Message: err.Error()}})
		}
		b = append(b, '\n')
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = conn.Write(b)
	}
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var req request
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.ID == nil {
			log.Printf("bad request line: %q", sc.Text())
			continue
		}
		go func() {
			res, rerr := a.handle(req)
			if rerr != nil {
				write(response{ID: *req.ID, Error: rerr})
			} else {
				write(response{ID: *req.ID, Result: res})
			}
		}()
	}
}

type startParams struct {
	Plan        *probe.Plan `json:"plan"`
	Retry       bool        `json:"retry"`
	WithSignal  bool        `json:"with_signal"`
	EagerStart  bool        `json:"eager_start"`
	SignalValue int         `json:"signal_value"`
}

type idParams struct {
	ID  string `json:"id"`
	Sig int    `json:"sig"`
}

const opTimeout = 20 * time.Second

func (a *app) handle(req request) (*result, *rpcError) {
	switch req.Method {
	case "health":
		return &result{Outcome: "ok", Value: map[string]any{"worker": a.workerRunning.Load()}}, nil
	case "start":
		var p startParams
		if err := json.Unmarshal(req.Params, &p); err != nil || p.Plan == nil || p.Plan.ID == "" {
			return nil, &rpcError{Code: -32602, Message: fmt.Sprintf("bad params: %v", err)}
		}
		return a.start(p), nil
	case "signal", "cancel", "terminate":
		var p idParams
		if err := json.Unmarshal(req.Params, &p); err != nil || p.ID == "" {
			return nil, &rpcError{Code: -32602, Message: fmt.Sprintf("bad params: %v", err)}
		}
		return a.control(req.Method, p), nil
	}
	return nil, &rpcError{Code: -32601, Message: "unknown method " + req.Method}
}

func unknown(err error) *result { return &result{Outcome: "unknown", Error: err.Error()} }

func (a *app) start(p startParams) *result {
	c, err := a.getClient()
	if err != nil {
		return unknown(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	opts := client.StartWorkflowOptions{
		ID:                                       p.Plan.ID,
		TaskQueue:                                probe.TaskQueue,
		WorkflowIDReusePolicy:                    enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}
	var run client.WorkflowRun
	if p.WithSignal {
		opts.WorkflowIDConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
		run, err = c.SignalWithStartWorkflow(ctx, p.Plan.ID, probe.SignalName, p.SignalValue, opts, probe.WorkflowName, *p.Plan)
	} else {
		if p.Retry {
			opts.WorkflowIDConflictPolicy = enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
		} else {
			opts.EnableEagerStart = p.EagerStart && a.workerRunning.Load()
		}
		run, err = c.ExecuteWorkflow(ctx, opts, probe.WorkflowName, *p.Plan)
	}
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return &result{Outcome: "ok", Value: map[string]any{"run_id": already.RunId, "already": true}}
		}
		var invalid *serviceerror.InvalidArgument
		if errors.As(err, &invalid) {
			return &result{Outcome: "failed", Error: err.Error()}
		}
		return unknown(err)
	}
	return &result{Outcome: "ok", Value: map[string]any{"run_id": run.GetRunID(), "already": false}}
}

func (a *app) control(method string, p idParams) *result {
	c, err := a.getClient()
	if err != nil {
		return unknown(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	switch method {
	case "signal":
		err = c.SignalWorkflow(ctx, p.ID, "", probe.SignalName, p.Sig)
	case "cancel":
		err = c.CancelWorkflow(ctx, p.ID, "")
	case "terminate":
		err = c.TerminateWorkflow(ctx, p.ID, "", "antithesis driver")
	}
	if err == nil {
		return &result{Outcome: "ok"}
	}
	var nf *serviceerror.NotFound
	if errors.As(err, &nf) {
		return &result{Outcome: "failed", Value: map[string]any{"not_found": true}, Error: err.Error()}
	}
	return unknown(err)
}
