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

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"os"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/setup"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(sqlv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var enableLegacy bool
	var allowPlannedMoves bool
	var allowCopyMoves bool
	var testFaultInjection bool
	var allowAutomaticResync, allowAutomaticRejoin bool
	var moveSourcesFile string
	var capacitySampler bool
	var groupConcurrency, moveConcurrency int
	var slowMemberDetection bool
	var memberCheckGrace, memberCheckSlow time.Duration
	var memberCheckBackground bool
	var fenceStatements bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager. "+
			"Pass --leader-elect=false to disable, e.g. for local development.")
	flag.BoolVar(&fenceStatements, "fence-statements", true,
		"With leader election on, check right before every SQL statement of the group controller that this process "+
			"still holds the leader lease, and send nothing otherwise (SQLOP-50). It sends no SQL itself.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableLegacy, "enable-legacy-controllers", false,
		"Register the two controllers inherited from v0.46 (SQLServerInstance, SQLServerAvailabilityGroup) and, "+
			"unless ENABLE_WEBHOOKS=false, their webhooks. Off by default; their CRDs and RBAC are in config/legacy.")
	flag.BoolVar(&allowPlannedMoves, "allow-planned-moves", false,
		"Allow SQLInstanceSet spec.failover.plannedMoves=true to take effect. Off by default and set by no manifest: "+
			"the planned move (OFFLINE, FORCE_FAILOVER_ALLOW_DATA_LOSS, SET ROLE, RESUME) is enabled only after design "+
			"tests T01 and T03 pass in the test environment.")
	flag.BoolVar(&allowCopyMoves, "allow-copy-moves", false,
		"Let the operator add, move and remove copies of databases between members (copy changes: ADD REPLICA, "+
			"seeding, REMOVE REPLICA, drop of the old copy) and run the rebalance planner for sets with "+
			"spec.rebalance.enabled. Off by default: an open copy change pauses and the planner only reports.")
	flag.BoolVar(&testFaultInjection, "test-fault-injection", false,
		"TEST ONLY (dev failure test T32): honour SQLOP_FAULT_AT=<copy change step>, which stops the process right after "+
			"that step is recorded. Without this flag SQLOP_FAULT_AT is ignored. Never set in production.")
	flag.BoolVar(&allowAutomaticResync, "allow-automatic-resync", false,
		"Let the operator send SET (ROLE = SECONDARY) / RESUME by itself outside a move it made (a replica its "+
			"primary shows SUSPEND_FROM_PARTNER) and demote a returned stale primary. Off by default: it only reports.")
	flag.BoolVar(&allowAutomaticRejoin, "allow-automatic-rejoin", false,
		"Let the operator rejoin a replica by itself (REMOVE REPLICA, DROP AVAILABILITY GROUP on that member, "+
			"log restore, ADD REPLICA, JOIN, attach) for groups that also opt in (spec.resync.automaticRejoin). "+
			"Off by default: it only reports.")
	flag.DurationVar(&memberCheckGrace, "member-check-grace", 60*time.Second,
		"How long the member checks of a member that answered before may fail (or lose a lock: contended) "+
			"before its groups report it "+
			"unobserved (PrimaryUnobserved, Protected=False). Within it a group holds: it decides nothing and changes no "+
			"condition. 0 reports a failed check at once. Every failed check is logged and counted either way.")
	flag.DurationVar(&memberCheckSlow, "member-check-slow", 2*time.Second,
		"A member check that answered after more than this is logged and counted as slow (not as a failure).")
	flag.BoolVar(&memberCheckBackground, "member-check-background", true,
		"A group pass takes a member's last check (up to 30 s old) without waiting while the next check runs in the "+
			"background; a pass that sent a statement still waits for a fresh one. false: every pass waits for a check "+
			"older than 5 s (the behaviour before SQLOP-33; on production a pass then waited for all three members' "+
			"multi-second checks in turn).")
	flag.StringVar(&moveSourcesFile, "move-sources-file", "",
		"Allowlist of old-tier source endpoints for SQLDatabaseMove (address, credential Secret, "+
			"certificate pin). Empty (the default) disables every source access of the move controller. "+
			"Mount it from a ConfigMap only cluster admins write.")
	flag.BoolVar(&capacitySampler, "capacity-sampler", false,
		"If set, every SQLInstanceSet member is sampled once a minute (CPU, memory, workers, copies, "+
			"data volume) and the set's condition ScaleOutRecommended is written; it only recommends.")
	flag.IntVar(&groupConcurrency, "group-concurrency", 1,
		"Reconcile workers of the SQLDatabaseGroup controller (different groups in parallel; one pass per group at a time). "+
			"Above 1, planned moves requested by annotation are not limited per member: several OFFLINE / FORCE_FAILOVER "+
			"statements can run on one member at once (not tested on real SQL Server).")
	flag.IntVar(&moveConcurrency, "move-concurrency", 1,
		"Reconcile workers of the SQLDatabaseMove controller (different moves in parallel; "+
			"cutovers and rollbacks are queued first).")
	flag.BoolVar(&slowMemberDetection, "slow-member-detection", false,
		"If set, members of every SQLInstanceSet with spec.slowMember.detection=Report are read every 10 s "+
			"(log write latency, commit waits) and judged: status.memberHealth, conditions, events and "+
			"metrics. It only reports.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	// Zap logger defaults to production (structured JSON). Pass --zap-devel=true on
	// the command line during local development to switch to a human-readable
	// console encoder.
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       sqlv1alpha1.LeaderElectionID,
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to create manager")
		os.Exit(1)
	}

	operatorNamespace := os.Getenv("POD_NAMESPACE")
	if operatorNamespace == "" {
		operatorNamespace = "sqlop-system"
	}
	statementFence := statementFence(mgr, enableLeaderElection, fenceStatements)
	if err := setup.Controllers(mgr, setup.Options{
		OperatorNamespace:         operatorNamespace,
		EnableLegacyControllers:   enableLegacy,
		EnableLegacyWebhooks:      enableLegacy && os.Getenv("ENABLE_WEBHOOKS") != "false",
		AllowPlannedMoves:         allowPlannedMoves,
		AllowCopyMoves:            allowCopyMoves,
		CopyMoveFaultAt:           faultAt(testFaultInjection),
		AllowAutomaticResync:      allowAutomaticResync,
		AllowAutomaticRejoin:      allowAutomaticRejoin,
		MemberCheckGrace:          memberCheckGrace,
		MemberCheckSlow:           memberCheckSlow,
		MemberCheckBackground:     memberCheckBackground,
		MoveSourcesFile:           moveSourcesFile,
		EnableCapacitySampler:     capacitySampler,
		GroupConcurrency:          groupConcurrency,
		MoveConcurrency:           moveConcurrency,
		EnableSlowMemberDetection: slowMemberDetection,
		StatementFence:            statementFence,
	}); err != nil {
		setupLog.Error(err, "Failed to set up controllers")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// statementFence is the group controller's statement fence: the leader lease must be held by this
// process (SQLOP-50). nil without leader election (with a warning: two instances would both act),
// with --fence-statements=false, or outside a pod (the lease namespace is unknown).
func statementFence(mgr ctrl.Manager, leaderElection, enabled bool) func(context.Context) error {
	if !leaderElection {
		setupLog.Info("WARNING: leader election is off; a second operator instance would send statements too")
		return nil
	}
	if !enabled {
		setupLog.Info("statement fence off (--fence-statements=false)")
		return nil
	}
	ns := group.LeaseNamespace()
	host, err := os.Hostname()
	if ns == "" || err != nil {
		setupLog.Info("statement fence off: not running in a pod (lease namespace or hostname unknown)")
		return nil
	}
	return group.LeaseFence(mgr.GetAPIReader(), ns, sqlv1alpha1.LeaderElectionID, host, nil)
}

// faultAt is SQLOP_FAULT_AT, honoured only with --test-fault-injection (inert otherwise).
func faultAt(enabled bool) string {
	v := os.Getenv("SQLOP_FAULT_AT")
	if !enabled || v == "" {
		return ""
	}
	setupLog.Info("TEST FAULT INJECTION is on: the operator stops right after recording this copy change step",
		"SQLOP_FAULT_AT", v)
	return v
}
