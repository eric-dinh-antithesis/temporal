package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"go.temporal.io/api/workflowservice/v1"
	"hegel.dev/go/hegel"

	"temporal-antithesis/workload/probe"
)

const (
	maxOpen = 40
	// How long the quiescent check waits for the cluster to serve again.
	recoverDeadline = 5 * time.Minute
	// How long it then waits for every workflow to finish. The longest plan
	// runs for under a minute without faults; the rest is margin for the
	// server's own recovery (task queue rescans, shard moves, timeouts).
	finishDeadline = 10 * time.Minute
)

type machine struct {
	m       *model
	clients []*clientConn
}

func (mc *machine) drawClient(tc hegel.TestCase) *clientConn {
	return mc.clients[hegel.Draw(tc, hegel.Integers(0, len(mc.clients)-1))]
}

func drawPlan(tc hegel.TestCase, id string) probe.Plan {
	p := probe.Plan{ID: id}
	n := hegel.Draw(tc, hegel.Integers(0, 4))
	kinds := []string{probe.KindTimer, probe.KindActivity, probe.KindHeartbeat, probe.KindLocal, probe.KindChild}
	for range n {
		s := probe.Step{Kind: hegel.Draw(tc, hegel.SampledFrom(kinds))}
		switch s.Kind {
		case probe.KindTimer:
			s.Millis = hegel.Draw(tc, hegel.Integers(0, 3000))
		case probe.KindChild:
			s.Millis = hegel.Draw(tc, hegel.Integers(0, 1000))
		default:
			s.Millis = hegel.Draw(tc, hegel.Integers(0, 1500))
		}
		if s.Kind != probe.KindTimer && hegel.Draw(tc, hegel.WeightedBooleans(0.2)) {
			s.FailTimes = hegel.Draw(tc, hegel.Integers(1, 2))
		}
		p.Steps = append(p.Steps, s)
	}
	p.Signals = hegel.Draw(tc, hegel.Integers(0, 3))
	if hegel.Draw(tc, hegel.WeightedBooleans(0.25)) {
		p.CAN = hegel.Draw(tc, hegel.Integers(1, 2))
	}
	return p
}

// RuleStart starts a new workflow, sometimes with signal-with-start or eager start.
func (mc *machine) RuleStart(tc hegel.TestCase) {
	m := mc.m
	m.mu.Lock()
	if m.openCount() >= maxOpen {
		m.mu.Unlock()
		return
	}
	m.nextSeq++
	seq := m.nextSeq
	m.mu.Unlock()

	plan := drawPlan(tc, fmt.Sprintf("wf-%d", seq))
	withSignal := plan.Signals > 0 && hegel.Draw(tc, hegel.WeightedBooleans(0.3))
	eager := !withSignal && hegel.Draw(tc, hegel.WeightedBooleans(0.3))
	cc := mc.drawClient(tc)

	w := &wf{seq: seq, plan: plan, created: time.Now(),
		sigSent: map[int]bool{}, sigAcked: map[int]bool{}, sigInFlight: map[int]bool{}}
	m.mu.Lock()
	m.wfs[plan.ID] = w
	w.startSent = true
	w.startInFlight++
	if withSignal {
		w.sigSent[1] = true
	}
	m.mu.Unlock()
	params := map[string]any{"plan": plan, "with_signal": withSignal, "eager_start": eager, "signal_value": 1}
	st, _ := cc.call("start", params, ruleTimeout, m.startDone(w, false, withSignal))
	if st == notSent {
		m.mu.Lock()
		w.startInFlight--
		w.startSent = false
		if withSignal {
			delete(w.sigSent, 1)
		}
		// Never sent: forget it, the ID stays unused.
		delete(m.wfs, plan.ID)
		m.mu.Unlock()
	}
}

// RuleRetryStart resends the start of a workflow whose start outcome is unknown.
func (mc *machine) RuleRetryStart(tc hegel.TestCase) {
	m := mc.m
	m.mu.Lock()
	cands := m.sorted(func(w *wf) bool { return w.startSent && !w.startAcked && w.startInFlight == 0 })
	m.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	w := cands[hegel.Draw(tc, hegel.Integers(0, len(cands)-1))]
	mc.retryStart(mc.drawClient(tc), w, ruleTimeout)
}

func (mc *machine) retryStart(cc *clientConn, w *wf, wait time.Duration) callStatus {
	m := mc.m
	m.mu.Lock()
	w.startInFlight++
	m.mu.Unlock()
	st, _ := cc.call("start", map[string]any{"plan": w.plan, "retry": true}, wait, m.startDone(w, true, false))
	if st == notSent {
		m.mu.Lock()
		w.startInFlight--
		m.mu.Unlock()
	}
	return st
}

// RuleSignal sends one of a workflow's signals that isn't acknowledged yet.
func (mc *machine) RuleSignal(tc hegel.TestCase) {
	m := mc.m
	m.mu.Lock()
	cands := m.sorted(func(w *wf) bool {
		return w.startAcked && !w.closed && len(w.sigAcked)+len(w.sigInFlight) < w.plan.Signals
	})
	m.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	w := cands[hegel.Draw(tc, hegel.Integers(0, len(cands)-1))]
	m.mu.Lock()
	var ids []int
	for id := 1; id <= w.plan.Signals; id++ {
		if !w.sigAcked[id] && !w.sigInFlight[id] {
			ids = append(ids, id)
		}
	}
	m.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	mc.sendSignal(mc.drawClient(tc), w, ids[hegel.Draw(tc, hegel.Integers(0, len(ids)-1))], ruleTimeout)
}

func (mc *machine) sendSignal(cc *clientConn, w *wf, id int, wait time.Duration) callStatus {
	m := mc.m
	m.mu.Lock()
	// The workflow can only have finished before this signal arrives if this
	// signal was already sent once, along with all the others.
	priorSent := w.sigSent[id]
	w.sigSent[id] = true
	mayBeGone := priorSent && w.allSignalsSent()
	w.sigInFlight[id] = true
	m.mu.Unlock()
	st, _ := cc.call("signal", map[string]any{"id": w.plan.ID, "sig": id}, wait, m.controlDone(w, "signal", id, priorSent, mayBeGone))
	if st == notSent {
		m.mu.Lock()
		delete(w.sigInFlight, id)
		m.mu.Unlock()
	}
	return st
}

// RuleCancel requests cancellation of a running workflow, rarely.
func (mc *machine) RuleCancel(tc hegel.TestCase) {
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.1)) {
		return
	}
	mc.control(tc, "cancel")
}

// RuleTerminate terminates a running workflow, rarely.
func (mc *machine) RuleTerminate(tc hegel.TestCase) {
	if !hegel.Draw(tc, hegel.WeightedBooleans(0.05)) {
		return
	}
	mc.control(tc, "terminate")
}

func (mc *machine) control(tc hegel.TestCase, method string) {
	m := mc.m
	m.mu.Lock()
	cands := m.sorted(func(w *wf) bool { return w.startAcked && !w.closed })
	m.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	w := cands[hegel.Draw(tc, hegel.Integers(0, len(cands)-1))]
	m.mu.Lock()
	mayBeGone := w.allSignalsSent() || w.cancelSent || w.termSent
	if method == "cancel" {
		w.cancelSent = true
	} else {
		w.termSent = true
	}
	m.mu.Unlock()
	mc.drawClient(tc).call(method, map[string]any{"id": w.plan.ID}, ruleTimeout, m.controlDone(w, method, 0, true, mayBeGone))
}

// RuleCheck reads a workflow through the driver's own client, and checks
// that an acknowledged workflow exists and that a closed one closed as the
// driver's requests allow.
func (mc *machine) RuleCheck(tc hegel.TestCase) {
	m := mc.m
	m.mu.Lock()
	cands := m.sorted(func(w *wf) bool { return w.startAcked && !w.closed && !w.checkInFlight })
	m.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	w := cands[hegel.Draw(tc, hegel.Integers(0, len(cands)-1))]
	mc.check(w, 3*time.Second)
}

func (mc *machine) check(w *wf, timeout time.Duration) (closed bool) {
	m := mc.m
	m.mu.Lock()
	if w.checkInFlight || w.closed {
		m.mu.Unlock()
		return w.closed
	}
	w.checkInFlight = true
	m.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	d, err := m.describe(ctx, w.plan.ID)
	cancel()
	m.mu.Lock()
	defer m.mu.Unlock()
	w.checkInFlight = false
	if err != nil {
		return false
	}
	if m.judge(w, d) {
		w.closed = true
		delete(m.wfs, w.plan.ID)
	}
	return w.closed
}

// InvariantQuiescent runs with faults paused. It waits for the cluster and
// clients to recover, delivers every signal the workflows still wait for,
// and checks that every workflow finishes.
func (mc *machine) InvariantQuiescent(tc hegel.TestCase) {
	m := mc.m
	log.Printf("quiescent check: waiting for the cluster to recover")
	start := time.Now()
	recovered, why := mc.waitRecovered(recoverDeadline)
	assert.Always(recovered, "the cluster recovers once faults stop", map[string]any{"waiting_for": why, "waited_s": time.Since(start).Seconds()})
	if !recovered {
		log.Printf("quiescent check: cluster did not recover: %s", why)
		return
	}
	m.mu.Lock()
	open := m.sorted(func(w *wf) bool { return !w.closed })
	m.mu.Unlock()
	assert.SometimesGreaterThan(len(open), 10, "a quiescent check waits for many open workflows", map[string]any{"open": len(open)})
	log.Printf("quiescent check assertions start: %d open workflows (recovered after %.1fs)", len(open), time.Since(start).Seconds())

	deadline := time.Now().Add(finishDeadline)
	next := 0
	for time.Now().Before(deadline) {
		m.mu.Lock()
		open = m.sorted(func(w *wf) bool { return !w.closed })
		m.mu.Unlock()
		if len(open) == 0 {
			break
		}
		for _, w := range open {
			cc := mc.clients[next%len(mc.clients)]
			next++
			m.mu.Lock()
			needStart := !w.startAcked && w.startInFlight == 0
			var sigs []int
			if w.startAcked {
				for id := 1; id <= w.plan.Signals; id++ {
					if !w.sigAcked[id] && !w.sigInFlight[id] {
						sigs = append(sigs, id)
					}
				}
			}
			acked := w.startAcked
			m.mu.Unlock()
			if needStart {
				mc.retryStart(cc, w, 0)
			}
			for _, id := range sigs {
				mc.sendSignal(cc, w, id, 0)
			}
			if acked {
				mc.check(w, 5*time.Second)
			}
		}
		time.Sleep(time.Second)
	}

	m.mu.Lock()
	open = m.sorted(func(w *wf) bool { return !w.closed })
	m.mu.Unlock()
	stuck := []map[string]any{}
	for i, w := range open {
		if i >= 8 {
			break
		}
		m.mu.Lock()
		d := w.details()
		m.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if desc, err := m.describe(ctx, w.plan.ID); err == nil {
			d["server"] = desc.info
		} else {
			d["server_error"] = err.Error()
		}
		cancel()
		stuck = append(stuck, d)
	}
	assert.Always(len(open) == 0, "every workflow finishes once faults stop",
		map[string]any{"unfinished": len(open), "examples": stuck, "waited_s": time.Since(start).Seconds()})
	if len(open) > 0 {
		log.Printf("quiescent check: %d workflows did not finish: %v", len(open), stuck)
	}

	// The clients answer everything they were asked.
	ok, why := waitFor(time.Minute, func() (bool, string) {
		for _, cc := range mc.clients {
			if n, oldest := cc.outstanding(); n > 0 {
				return false, fmt.Sprintf("%s has %d outstanding, oldest %.1fs", cc.name, n, oldest.Seconds())
			}
		}
		return true, ""
	})
	assert.Always(ok, "every client answers once faults stop", map[string]any{"waiting_for": why})
	log.Printf("quiescent check done after %.1fs", time.Since(start).Seconds())
}

// waitRecovered waits until the frontend answers and every client's worker runs.
func (mc *machine) waitRecovered(d time.Duration) (bool, string) {
	return waitFor(d, func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := mc.m.direct.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: probe.Namespace})
		cancel()
		if err != nil {
			return false, "frontend: " + err.Error()
		}
		for _, cc := range mc.clients {
			answered, worker := cc.health(2 * time.Second)
			if !answered {
				return false, "client " + cc.name + " does not answer"
			}
			if !worker {
				return false, "client " + cc.name + " has no running worker"
			}
		}
		return true, ""
	})
}

// waitFor polls cond every second until it holds or d passes, logging each
// new reason it gives for not holding.
func waitFor(d time.Duration, cond func() (bool, string)) (bool, string) {
	deadline := time.Now().Add(d)
	last := ""
	for {
		ok, why := cond()
		if ok {
			return true, ""
		}
		if why != last {
			log.Printf("waiting: %s", why)
			last = why
		}
		if time.Now().After(deadline) {
			return false, why
		}
		time.Sleep(time.Second)
	}
}
