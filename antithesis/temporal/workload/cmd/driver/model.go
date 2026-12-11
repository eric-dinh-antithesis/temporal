package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"temporal-antithesis/workload/probe"
)

// wf is everything the driver knows about one workflow ID.
type wf struct {
	seq     int
	plan    probe.Plan
	created time.Time

	// Start: sent at least once; acknowledged (it exists); starts in flight.
	startSent     bool
	startAcked    bool
	startInFlight int
	startUnknown  bool // some start attempt had an unknown outcome
	runID         string

	sigSent     map[int]bool
	sigAcked    map[int]bool
	sigInFlight map[int]bool

	cancelSent, cancelAcked bool
	termSent, termAcked     bool

	checkInFlight bool
	closed        bool
}

func (w *wf) allSignalsSent() bool {
	for id := 1; id <= w.plan.Signals; id++ {
		if !w.sigSent[id] {
			return false
		}
	}
	return true
}

func (w *wf) details() map[string]any {
	return map[string]any{
		"id": w.plan.ID, "run_id": w.runID, "plan": w.plan, "age_s": time.Since(w.created).Seconds(),
		"start_sent": w.startSent, "start_acked": w.startAcked, "start_unknown": w.startUnknown,
		"signals_sent": keys(w.sigSent), "signals_acked": keys(w.sigAcked),
		"cancel_sent": w.cancelSent, "cancel_acked": w.cancelAcked,
		"terminate_sent": w.termSent, "terminate_acked": w.termAcked,
	}
}

func keys(m map[int]bool) []int {
	ks := []int{}
	for k := range m {
		ks = append(ks, k)
	}
	sort.Ints(ks)
	return ks
}

type model struct {
	mu      sync.Mutex
	wfs     map[string]*wf
	nextSeq int
	active  atomic.Bool

	direct client.Client
}

func newModel() *model {
	return &model{wfs: map[string]*wf{}}
}

// sorted returns the workflows that pass keep, in creation order, so that a
// hegel draw over them is deterministic.
func (m *model) sorted(keep func(*wf) bool) []*wf {
	var out []*wf
	for _, w := range m.wfs {
		if keep(w) {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out
}

func (m *model) openCount() int {
	n := 0
	for _, w := range m.wfs {
		if !w.closed {
			n++
		}
	}
	return n
}

func (m *model) clientLost(name string, n int) {
	if m.active.Load() {
		assert.Reachable("a client restarts", map[string]any{"client": name, "lost_ops": n})
	}
}

// --- outcomes ---

type startValue struct {
	RunID   string `json:"run_id"`
	Already bool   `json:"already"`
}

func (m *model) startDone(w *wf, retry, withSignal bool) func(*op, *outcome, bool) {
	return func(o *op, res *outcome, lost bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.startInFlight--
		if lost || res.Outcome == "unknown" {
			w.startUnknown = true
			if m.active.Load() {
				assert.Reachable("a workflow start has an unknown outcome", map[string]any{"id": w.plan.ID})
			}
			return
		}
		if res.Outcome != "ok" {
			assert.Unreachable("a workflow start is rejected as invalid", map[string]any{"wf": w.details(), "error": res.Error})
			return
		}
		var v startValue
		_ = json.Unmarshal(res.Value, &v)
		if retry {
			assert.Sometimes(v.Already, "a retried start finds the workflow already exists", map[string]any{"id": w.plan.ID})
			assert.Sometimes(!v.Already, "a retried start creates the workflow", map[string]any{"id": w.plan.ID})
		}
		w.startAcked = true
		if w.runID == "" {
			w.runID = v.RunID
		}
		if withSignal && !v.Already {
			w.sigAcked[1] = true
		}
	}
}

// controlDone handles the outcome of a signal, cancel or terminate.
// mayBeGone says whether the workflow could have closed before this request
// arrived, judged from what the driver had sent before it.
func (m *model) controlDone(w *wf, method string, sig int, priorSent, mayBeGone bool) func(*op, *outcome, bool) {
	return func(o *op, res *outcome, lost bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if method == "signal" {
			delete(w.sigInFlight, sig)
		}
		if lost || res.Outcome == "unknown" {
			if m.active.Load() {
				d := map[string]any{"id": w.plan.ID}
				switch method {
				case "signal":
					assert.Reachable("a signal has an unknown outcome", d)
				case "cancel":
					assert.Reachable("a cancel has an unknown outcome", d)
				case "terminate":
					assert.Reachable("a terminate has an unknown outcome", d)
				}
			}
			return
		}
		if res.Outcome == "failed" {
			// NotFound: the workflow is closed, or lost. Judge by what had
			// been sent by the time the answer arrived: a signal sent
			// concurrently may have let the workflow finish first.
			mayBeGone = mayBeGone || w.cancelSent || w.termSent
			if method != "signal" || priorSent {
				mayBeGone = mayBeGone || w.allSignalsSent()
			}
			assert.Always(mayBeGone, "a request never finds a workflow missing while it must still be running",
				map[string]any{"method": method, "signal": sig, "error": res.Error, "client": o.client, "wf": w.details()})
			return
		}
		switch method {
		case "signal":
			w.sigAcked[sig] = true
		case "cancel":
			w.cancelAcked = true
		case "terminate":
			w.termAcked = true
		}
	}
}

// --- checks against the server ---

type described struct {
	found         bool
	hasCompletion bool
	status        enums.WorkflowExecutionStatus
	result        string
	info          map[string]any
}

// describe reads a workflow's latest run through the driver's own client.
// It returns an error when the server couldn't answer.
func (m *model) describe(ctx context.Context, id string) (described, error) {
	resp, err := m.direct.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		var nf *serviceerror.NotFound
		if errors.As(err, &nf) {
			return described{found: false, info: map[string]any{"error": err.Error()}}, nil
		}
		return described{}, err
	}
	info := resp.GetWorkflowExecutionInfo()
	d := described{found: true, status: info.GetStatus(), info: map[string]any{
		"status":             info.GetStatus().String(),
		"run_id":             info.GetExecution().GetRunId(),
		"history_length":     info.GetHistoryLength(),
		"pending_activities": len(resp.GetPendingActivities()),
		"pending_children":   len(resp.GetPendingChildren()),
	}}
	if pwt := resp.GetPendingWorkflowTask(); pwt != nil {
		d.info["pending_workflow_task"] = map[string]any{"state": pwt.GetState().String(), "attempt": pwt.GetAttempt(),
			"scheduled": pwt.GetScheduledTime().AsTime().String()}
	}
	for i, pa := range resp.GetPendingActivities() {
		if i >= 3 {
			break
		}
		d.info[fmt.Sprintf("pending_activity_%d", i)] = map[string]any{"state": pa.GetState().String(), "attempt": pa.GetAttempt(),
			"last_failure": pa.GetLastFailure().GetMessage(), "worker": pa.GetLastWorkerIdentity()}
	}
	if d.status == enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		runID := info.GetExecution().GetRunId()
		found, err := m.readResult(ctx, id, runID, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT, &d)
		if err != nil {
			return described{}, err
		}
		d.hasCompletion = found
		if !found {
			// Read the whole history to see what the server has for this run.
			var full described
			full.info = map[string]any{}
			ok, err := m.readResult(ctx, id, runID, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT, &full)
			d.info["close_filter_events"] = d.info["events"]
			d.info["full_history_events"] = full.info["events"]
			d.info["full_history_has_completion"] = ok
			d.info["full_history_result"] = full.result
			if err != nil {
				d.info["full_history_error"] = err.Error()
			}
		}
	}
	return d, nil
}

// readResult reads a run's history with the given filter, records the event
// types it returned in d.info["events"], and decodes the completion result
// into d.result. It returns whether a completion event was found.
func (m *model) readResult(ctx context.Context, id, runID string, filter enums.HistoryEventFilterType, d *described) (bool, error) {
	it := m.direct.GetWorkflowHistory(ctx, id, runID, false, filter)
	var types []string
	found := false
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			return false, err
		}
		types = append(types, ev.GetEventType().String())
		if attrs := ev.GetWorkflowExecutionCompletedEventAttributes(); attrs != nil {
			found = true
			if err := converter.GetDefaultDataConverter().FromPayloads(attrs.GetResult(), &d.result); err != nil {
				d.result = "undecodable: " + err.Error()
			}
		}
	}
	if len(types) > 40 {
		types = append(types[:20], append([]string{"..."}, types[len(types)-20:]...)...)
	}
	d.info["events"] = types
	return found, nil
}

// judge checks a description against the model, and returns whether the
// workflow is closed and verified, so the model can forget it.
func (m *model) judge(w *wf, d described) bool {
	details := map[string]any{"wf": w.details(), "server": d.info}
	assert.Always(d.found || !w.startAcked, "an acknowledged workflow is never lost", details)
	if !d.found {
		return false
	}
	switch d.status {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		return false
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		assert.Always(!w.termAcked, "a workflow closes only with a status the driver's requests allow", details)
		details["result"] = d.result
		details["expected"] = probe.Expected(w.plan)
		assert.Always(d.hasCompletion, "a completed workflow's history holds its completion event", details)
		if d.hasCompletion {
			assert.Always(d.result == probe.Expected(w.plan), "a completed workflow returns the result of its whole plan", details)
		}
		assert.Sometimes(w.plan.CAN > 0, "a workflow completes after continuing as new", details)
		assert.Sometimes(hasChild(w.plan), "a workflow with a child workflow completes", details)
		assert.Sometimes(w.cancelAcked, "a workflow completes although its cancellation was acknowledged", details)
		assert.Sometimes(w.startUnknown, "a workflow whose start outcome was unknown completes", details)
	case enums.WORKFLOW_EXECUTION_STATUS_CANCELED:
		assert.Always(w.cancelSent && !w.termAcked, "a workflow closes only with a status the driver's requests allow", details)
		assert.Reachable("a workflow is canceled", details)
	case enums.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		assert.Always(w.termSent, "a workflow closes only with a status the driver's requests allow", details)
		assert.Reachable("a workflow is terminated", details)
	default:
		assert.Always(false, "a workflow closes only with a status the driver's requests allow", details)
	}
	log.Printf("workflow %s closed as %s", w.plan.ID, d.status)
	return true
}

func hasChild(p probe.Plan) bool {
	for _, s := range p.Steps {
		if s.Kind == probe.KindChild {
			return true
		}
	}
	return false
}
