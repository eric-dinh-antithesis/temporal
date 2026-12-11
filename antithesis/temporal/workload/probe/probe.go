// Package probe holds the workflow and activity that the client containers run,
// and the function the driver uses to compute what a completed probe returns.
//
// A probe runs its steps (timers, activities, local activities, child
// workflows), may continue as new a few times, and then waits until it has
// received every signal ID in 1..Signals. Its result is a pure function of its
// plan, so the driver can check it.
package probe

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	Namespace  = "probe"
	TaskQueue  = "probe"
	SignalName = "sig"
	// WorkflowName and ActivityName are registered explicitly so the driver and
	// clients agree on them.
	WorkflowName = "Probe"
	ActivityName = "ProbeActivity"
)

// Step kinds.
const (
	KindTimer     = "timer"
	KindActivity  = "activity"
	KindHeartbeat = "heartbeat"
	KindLocal     = "local"
	KindChild     = "child"
)

type Step struct {
	Kind      string `json:"kind"`
	Millis    int    `json:"millis"`
	FailTimes int    `json:"fail_times,omitempty"`
}

type Plan struct {
	ID      string `json:"id"`
	Steps   []Step `json:"steps"`
	Signals int    `json:"signals"`
	// CAN is how many more times this workflow continues as new.
	CAN int `json:"can"`
	// Gen, Acc and Got carry state across continue-as-new.
	Gen int    `json:"gen"`
	Acc string `json:"acc"`
	Got []int  `json:"got,omitempty"`
}

type ActivityInput struct {
	Key       string `json:"key"`
	Millis    int    `json:"millis"`
	FailTimes int    `json:"fail_times"`
	Heartbeat bool   `json:"heartbeat"`
}

func stepKey(p Plan, i int, s Step) string {
	return fmt.Sprintf("g%d.%d.%s.%d", p.Gen, i, s.Kind, s.Millis)
}

// ChildPlan is the plan a probe's child step runs.
func ChildPlan(p Plan, i int, s Step) Plan {
	return Plan{
		ID: fmt.Sprintf("%s-c%d-%d", p.ID, p.Gen, i),
		Steps: []Step{
			{Kind: KindActivity, Millis: s.Millis, FailTimes: s.FailTimes},
			{Kind: KindTimer, Millis: s.Millis},
		},
	}
}

func signalSuffix(n int) string {
	ids := make([]string, n)
	for i := range n {
		ids[i] = strconv.Itoa(i + 1)
	}
	return "sig=" + strings.Join(ids, ",")
}

// Expected is the result of a probe that ran its whole plan.
func Expected(p Plan) string {
	acc := p.Acc
	for {
		for i, s := range p.Steps {
			acc += expectedStep(p, i, s) + ";"
		}
		if p.CAN == 0 {
			return acc + signalSuffix(p.Signals)
		}
		p.CAN--
		p.Gen++
	}
}

func expectedStep(p Plan, i int, s Step) string {
	if s.Kind == KindChild {
		return "child(" + Expected(ChildPlan(p, i, s)) + ")"
	}
	return stepKey(p, i, s)
}

func activityOptions(s Step) workflow.ActivityOptions {
	o := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    500 * time.Millisecond,
			BackoffCoefficient: 2,
			MaximumInterval:    4 * time.Second,
		},
	}
	if s.Kind == KindHeartbeat {
		o.HeartbeatTimeout = 2 * time.Second
	}
	return o
}

func runStep(ctx workflow.Context, p Plan, i int, s Step) (string, error) {
	key := stepKey(p, i, s)
	switch s.Kind {
	case KindTimer:
		if err := workflow.Sleep(ctx, time.Duration(s.Millis)*time.Millisecond); err != nil {
			return "", err
		}
		return key, nil
	case KindActivity, KindHeartbeat:
		actx := workflow.WithActivityOptions(ctx, activityOptions(s))
		var r string
		err := workflow.ExecuteActivity(actx, ActivityName, ActivityInput{
			Key: key, Millis: s.Millis, FailTimes: s.FailTimes, Heartbeat: s.Kind == KindHeartbeat,
		}).Get(actx, &r)
		return r, err
	case KindLocal:
		lctx := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
			// Without ScheduleToClose the SDK caps all attempts together at
			// StartToClose, and a slow worker legitimately fails the workflow.
			ScheduleToCloseTimeout: 10 * time.Minute,
			StartToCloseTimeout:    5 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    200 * time.Millisecond,
				BackoffCoefficient: 2,
				MaximumInterval:    2 * time.Second,
			},
		})
		var r string
		err := workflow.ExecuteLocalActivity(lctx, ActivityName, ActivityInput{
			Key: key, Millis: s.Millis, FailTimes: s.FailTimes,
		}).Get(lctx, &r)
		return r, err
	case KindChild:
		cp := ChildPlan(p, i, s)
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: cp.ID,
			TaskQueue:  TaskQueue,
		})
		var r string
		if err := workflow.ExecuteChildWorkflow(cctx, WorkflowName, cp).Get(cctx, &r); err != nil {
			return "", err
		}
		return "child(" + r + ")", nil
	}
	return "", temporal.NewNonRetryableApplicationError("unknown step kind "+s.Kind, "BadPlan", nil)
}

// Workflow is the probe workflow.
func Workflow(ctx workflow.Context, p Plan) (string, error) {
	assert.Sometimes(workflow.IsReplaying(ctx), "a probe workflow task replays history", map[string]any{"id": p.ID, "gen": p.Gen})

	got := map[int]bool{}
	for _, id := range p.Got {
		got[id] = true
	}
	ch := workflow.GetSignalChannel(ctx, SignalName)
	take := func(id int) {
		if id >= 1 && id <= p.Signals {
			got[id] = true
		}
	}
	drain := func() {
		for {
			var id int
			if !ch.ReceiveAsync(&id) {
				return
			}
			take(id)
		}
	}

	acc := p.Acc
	for i, s := range p.Steps {
		r, err := runStep(ctx, p, i, s)
		if err != nil {
			return "", err
		}
		acc += r + ";"
		drain()
	}
	drain()

	if p.CAN > 0 {
		next := p
		next.CAN--
		next.Gen++
		next.Acc = acc
		next.Got = sortedKeys(got)
		return "", workflow.NewContinueAsNewError(ctx, WorkflowName, next)
	}

	for len(got) < p.Signals {
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) {
			var id int
			c.Receive(ctx, &id)
			take(id)
		})
		sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		sel.Select(ctx)
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	ids := sortedKeys(got)
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = strconv.Itoa(id)
	}
	return acc + "sig=" + strings.Join(strs, ","), nil
}

func sortedKeys(m map[int]bool) []int {
	ks := make([]int, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// Activity is the probe activity, used both as a regular and a local activity.
func Activity(ctx context.Context, in ActivityInput) (string, error) {
	attempt := 1
	if activity.IsActivity(ctx) {
		info := activity.GetInfo(ctx)
		attempt = int(info.Attempt)
		// A failing attempt ends with an error; one beyond the failures we
		// asked for means an earlier attempt was lost to a timeout or a dead worker.
		assert.Sometimes(attempt > in.FailTimes+1 && !info.IsLocalActivity,
			"an activity runs again after an attempt was lost", map[string]any{"key": in.Key, "attempt": attempt})
	}
	if attempt <= in.FailTimes {
		return "", errors.New("planned failure")
	}
	deadline := time.Now().Add(time.Duration(in.Millis) * time.Millisecond)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			break
		}
		step := left
		if in.Heartbeat && step > 300*time.Millisecond {
			step = 300 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(step):
		}
		if in.Heartbeat {
			activity.RecordHeartbeat(ctx, attempt)
		}
	}
	return in.Key, nil
}
