/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package setup registers the operator's controllers with a manager. It is shared by cmd/main.go
// and the tests that prove what a default installation runs and watches.
package setup

import (
	"fmt"
	"net"
	"time"

	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/dijarvrella/mssql-operator/internal/capacity"
	"github.com/dijarvrella/mssql-operator/internal/controller"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/health"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/move"
	"github.com/dijarvrella/mssql-operator/internal/rg"
	webhookv1alpha1 "github.com/dijarvrella/mssql-operator/internal/webhook/v1alpha1"
)

// Options selects what to register.
type Options struct {
	// OperatorNamespace is where the operator runs (allowed to reach the SQL pods on 1433).
	OperatorNamespace string
	// EnableLegacyControllers registers the two controllers inherited from v0.46
	// (SQLServerInstance, SQLServerAvailabilityGroup). Off by default: nothing in our deployment
	// uses them, their CRDs, webhooks and RBAC are not installed by default (config/legacy), and
	// their pod watch would make the manager cache every pod in the cluster.
	EnableLegacyControllers bool
	// EnableLegacyWebhooks registers the legacy kinds' validating webhooks (only with the legacy
	// controllers; needs the webhook certificates of config/legacy).
	EnableLegacyWebhooks bool
	// AllowPlannedMoves is --allow-planned-moves (default false; no manifest sets it). Without it
	// SQLInstanceSet spec.failover.plannedMoves=true is refused and never acted on.
	AllowPlannedMoves bool
	// AllowAutomaticResync is --allow-automatic-resync, AllowAutomaticRejoin --allow-automatic-rejoin
	// (both default false): without them the group controller only reports those remedies.
	AllowAutomaticResync bool
	AllowAutomaticRejoin bool
	// MemberCheckGrace is --member-check-grace (default 60 s): how long the checks of a member
	// that answered before may fail before a group reports it unobserved. MemberCheckSlow is
	// --member-check-slow (default 2 s): a check answered after more than this is reported slow.
	MemberCheckGrace time.Duration
	MemberCheckSlow  time.Duration
	// MemberCheckBackground is --member-check-background (default true): passes do not wait for a
	// member check older than the cache TTL (group.SnapshotCache.Background, SQLOP-33).
	MemberCheckBackground bool
	// AllowCopyMoves is --allow-copy-moves (default false): copy changes and the rebalance planner.
	AllowCopyMoves bool
	// CopyMoveFaultAt is SQLOP_FAULT_AT (dev failure test T32 only): stop after recording that step.
	CopyMoveFaultAt string
	// InstanceSet lets tests replace the SQL client and resolver; nil uses the production ones.
	InstanceSet *instanceset.Reconciler
	// DatabaseGroup lets tests replace the group controller's SQL access; nil uses the real one.
	DatabaseGroup *group.Reconciler
	// ResourceGovernor lets tests replace the Resource Governor controller's SQL access.
	ResourceGovernor *rg.Reconciler
	// MoveSourcesFile is --move-sources-file, the allowlist of old-tier sources ("" = no source
	// access for the move controller).
	MoveSourcesFile string
	// DatabaseMove lets tests replace the move controller's SQL access; nil uses the real one.
	DatabaseMove *move.Reconciler
	// EnableCapacitySampler is --capacity-sampler (default off): sample every member once a minute
	// as sa and write ScaleOutRecommended (SQLOP-20; it acts on nothing).
	EnableCapacitySampler bool
	// Capacity lets tests replace the capacity sampler; nil uses the real one. Used only with
	// EnableCapacitySampler.
	Capacity *capacity.Runner
	// GroupConcurrency (--group-concurrency) and MoveConcurrency (--move-concurrency) are the
	// reconcile workers of the SQLDatabaseGroup and SQLDatabaseMove controllers (0 = 1; SQLOP-33).
	GroupConcurrency int
	MoveConcurrency  int
	// EnableSlowMemberDetection is --slow-member-detection (default off): the sets with
	// spec.slowMember.detection=Report are judged (SQLOP-48; reads and status only).
	EnableSlowMemberDetection bool
	// SlowMemberAsync is --slow-member-async: off (default), report or on (SQLOP-50): a Slow
	// member's synchronous copies of groups led elsewhere go to asynchronous commit where another
	// synchronous copy is SYNCHRONIZED, and back once the member is Healthy.
	SlowMemberAsync string
	// Health lets tests replace the detector; nil uses the real one.
	Health *health.Runner
}

// Controllers registers the controllers selected by opts.
func Controllers(mgr ctrl.Manager, opts Options) error {
	r := opts.InstanceSet
	if r == nil {
		r = &instanceset.Reconciler{SQL: instanceset.TDSClient{}, Resolver: net.DefaultResolver}
	}
	r.Scheme = mgr.GetScheme()
	if r.Coordinator == nil {
		// The real coordinator: primaries from the groups' recorded state; planned moves only with
		// SQLInstanceSet spec.failover.plannedMoves.
		r.Coordinator = group.Coordinator{Reader: mgr.GetAPIReader(), Writer: mgr.GetClient(), AllowPlannedMoves: opts.AllowPlannedMoves}
	}
	r.AllowPlannedMoves = opts.AllowPlannedMoves
	r.OperatorNamespace = opts.OperatorNamespace
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("sqlinstanceset-controller")
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SQLInstanceSet controller: %w", err)
	}
	gr := opts.DatabaseGroup
	if gr == nil {
		gr = &group.Reconciler{}
	}
	gr.AllowPlannedMoves = opts.AllowPlannedMoves
	gr.AllowAutomaticResync = opts.AllowAutomaticResync
	gr.AllowAutomaticRejoin = opts.AllowAutomaticRejoin
	gr.CheckGrace, gr.CheckSlow, gr.CheckBackground = opts.MemberCheckGrace, opts.MemberCheckSlow, opts.MemberCheckBackground
	gr.AllowCopyMoves = opts.AllowCopyMoves
	gr.FaultAt = opts.CopyMoveFaultAt
	gr.SlowMemberAsync = opts.SlowMemberAsync
	if opts.GroupConcurrency > 0 {
		gr.MaxConcurrentReconciles = opts.GroupConcurrency
	}
	if err := gr.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SQLDatabaseGroup controller: %w", err)
	}
	if err := (&group.Rebalancer{AllowCopyMoves: opts.AllowCopyMoves, AllowPlannedMoves: opts.AllowPlannedMoves}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("rebalance planner: %w", err)
	}
	rr := opts.ResourceGovernor
	if rr == nil {
		rr = &rg.Reconciler{}
	}
	rr.Client = mgr.GetClient()
	if err := rr.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("resource governor controller: %w", err)
	}
	mr := opts.DatabaseMove
	if mr == nil {
		mr = &move.Reconciler{}
	}
	if mr.Sources == nil {
		// Read (and re-read on change) by the move controller itself: a bad or missing file
		// disables only the move controller's source access; the operator keeps running.
		mr.SourcesFile = opts.MoveSourcesFile
	}
	if opts.MoveConcurrency > 0 {
		mr.MaxConcurrentReconciles = opts.MoveConcurrency
	}
	if err := mr.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("SQLDatabaseMove controller: %w", err)
	}
	if opts.EnableCapacitySampler {
		cr := opts.Capacity
		if cr == nil {
			cr = &capacity.Runner{}
		}
		cr.Reader, cr.Client = mgr.GetAPIReader(), mgr.GetClient()
		if cr.Recorder == nil {
			cr.Recorder = mgr.GetEventRecorder("sqlinstanceset-capacity")
		}
		if err := mgr.Add(cr); err != nil {
			return fmt.Errorf("capacity sampler: %w", err)
		}
	}
	if opts.EnableSlowMemberDetection {
		hr := opts.Health
		if hr == nil {
			hr = &health.Runner{}
		}
		hr.Reader, hr.Client = mgr.GetAPIReader(), mgr.GetClient()
		if hr.Recorder == nil {
			hr.Recorder = mgr.GetEventRecorder("sqlinstanceset-health")
		}
		if err := mgr.Add(hr); err != nil {
			return fmt.Errorf("slow-member detection: %w", err)
		}
	}

	if !opts.EnableLegacyControllers {
		return nil
	}
	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("kubernetes client for the legacy controllers: %w", err)
	}
	if err := (&controller.SQLServerInstanceReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("legacy SQLServerInstance controller: %w", err)
	}
	if err := (&controller.SQLServerAvailabilityGroupReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), KubeClient: kubeClient, RestConfig: mgr.GetConfig(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("legacy SQLServerAvailabilityGroup controller: %w", err)
	}
	if opts.EnableLegacyWebhooks {
		if err := webhookv1alpha1.SetupSQLServerInstanceWebhookWithManager(mgr); err != nil {
			return fmt.Errorf("legacy SQLServerInstance webhook: %w", err)
		}
		if err := webhookv1alpha1.SetupSQLServerAvailabilityGroupWebhookWithManager(mgr); err != nil {
			return fmt.Errorf("legacy SQLServerAvailabilityGroup webhook: %w", err)
		}
	}
	return nil
}
