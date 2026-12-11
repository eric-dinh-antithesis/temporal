// Driver is the Antithesis workload driver for Temporal. It waits for the
// cluster and the client containers, registers the probe namespace, reports
// setup complete, and then runs a hegel state machine that starts, signals,
// cancels and terminates probe workflows through the clients, checking that
// no workflow is lost or stuck.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"math"
	"net"
	"os"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"google.golang.org/protobuf/types/known/durationpb"
	"hegel.dev/go/hegel"

	"temporal-antithesis/workload/probe"
)

// forever is a deadline no setup wait reaches: --setup-timeout bounds them.
const forever = 100 * 365 * 24 * time.Hour

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	hostPort := envOr("TEMPORAL_ADDRESS", "dns:///frontend:7233")
	port := envOr("CLIENT_PORT", "7000")
	m := newModel()
	mc := &machine{m: m}
	for _, name := range strings.Split(envOr("CLIENTS", "client1,client2,client3"), ",") {
		mc.clients = append(mc.clients, newClientConn(name, net.JoinHostPort(name, port), m))
	}

	// Wait until every client answers.
	waitFor(forever, func() (bool, string) {
		for _, cc := range mc.clients {
			if answered, _ := cc.health(2 * time.Second); !answered {
				return false, "client " + cc.name + " does not answer health"
			}
		}
		return true, ""
	})

	// The driver's own client, for admin setup and read-only checks.
	logger := tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn})))
	waitFor(forever, func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := client.DialContext(ctx, client.Options{HostPort: hostPort, Namespace: probe.Namespace, Logger: logger})
		if err != nil {
			return false, "dial frontend: " + err.Error()
		}
		m.direct = c
		return true, ""
	})

	// Register the namespace; "already exists" means an earlier attempt worked.
	waitFor(forever, func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := m.direct.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace:                        probe.Namespace,
			WorkflowExecutionRetentionPeriod: durationpb.New(7 * 24 * time.Hour),
		})
		var exists *serviceerror.NamespaceAlreadyExists
		if err != nil && !errors.As(err, &exists) {
			return false, "register namespace: " + err.Error()
		}
		return true, ""
	})

	// Wait until every client's worker runs, then until a workflow completes.
	waitFor(forever, func() (bool, string) { return mc.waitRecovered(0) })
	waitFor(forever, func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		plan := probe.Plan{ID: "setup-smoke", Steps: []probe.Step{{Kind: probe.KindActivity}, {Kind: probe.KindTimer, Millis: 10}}}
		run, err := m.direct.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: plan.ID, TaskQueue: probe.TaskQueue,
			WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		}, probe.WorkflowName, plan)
		if err != nil {
			return false, "start smoke workflow: " + err.Error()
		}
		var got string
		if err := run.Get(ctx, &got); err != nil {
			return false, "smoke workflow: " + err.Error()
		}
		if got != probe.Expected(plan) {
			return false, "smoke workflow returned " + got
		}
		return true, ""
	})

	log.Printf("setup complete")
	lifecycle.SetupComplete(map[string]any{"clients": len(mc.clients)})

	for {
		if _, err := os.Stat("/workload-active"); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	m.active.Store(true)
	assert.Reachable("the workload starts", nil)
	log.Printf("workload active")

	hegel.Workload(func(tc hegel.TestCase) {
		hegel.RunStateful(tc, mc,
			hegel.WithBoundedConcurrency(8),
			hegel.WithStatefulStepCount(math.MaxInt),
			hegel.WithPauseFaultsInvariants("InvariantQuiescent"),
		)
	},
		hegel.WithPhases(hegel.PhaseGenerate),
		hegel.WithDatabase(""),
		hegel.SuppressHealthCheck(hegel.AllHealthChecks()...),
	)
}
