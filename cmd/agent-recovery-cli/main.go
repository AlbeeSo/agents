/*
Copyright 2025.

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

// Package main implements agent-recovery-cli, an operational recovery tool designed
// to run as an ephemeral container attached to the agent-sandbox-controller Pod.
//
// The tool re-executes initRuntime and CSI mount operations for a given Sandbox
// by reading recovery parameters from Sandbox annotations. It shares the controller's
// RBAC permissions and kubeconfig via the ephemeral container mechanism.
//
// Usage:
//
//	agent-recovery-cli --sandbox <name> [--namespace <ns>] [--dry-run]
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/agent-runtime/storages"
	"github.com/openkruise/agents/pkg/sandbox-manager/config"
	"github.com/openkruise/agents/pkg/sandbox-manager/consts"
	"github.com/openkruise/agents/pkg/sandbox-manager/infra/sandboxcr"
	"github.com/openkruise/agents/pkg/servers/e2b/models"
	"github.com/openkruise/agents/pkg/utils"
	csimountutils "github.com/openkruise/agents/pkg/utils/csiutils"
)

const (
	// defaultAuditLogDir is the default directory for audit log files inside the container.
	defaultAuditLogDir = "/var/log/agent-recovery"

	// initRuntimeTimeout is the HTTP request timeout for the initRuntime call.
	initRuntimeTimeout = 30 * time.Second

	// defaultKubeClientQPS is the default QPS for the Kubernetes API client.
	defaultKubeClientQPS = 50

	// defaultKubeClientBurst is the default burst for the Kubernetes API client.
	defaultKubeClientBurst = 100
)

// cliOptions holds all command-line flag values parsed from the dedicated FlagSet.
type cliOptions struct {
	sandboxName      string
	sandboxNamespace string
	skipInitRuntime  bool
	skipCSIMount     bool
	dryRun           bool
	kubeClientQPS    float64
	kubeClientBurst  int
	auditLogDir      string
	kubeconfig       string
}

// recoveryPlan holds parsed recovery data extracted from Sandbox annotations.
// It drives the two recovery operations: initRuntime and CSI mount.
type recoveryPlan struct {
	// InitRuntimeOpts contains the deserialized InitRuntimeOptions from the
	// AnnotationInitRuntimeRequest annotation. Nil if the annotation is absent.
	InitRuntimeOpts *config.InitRuntimeOptions

	// CSIMountConfigs is the list of CSI volume configurations from the
	// ExtensionKeyClaimWithCSIMount_MountConfig annotation. Empty if absent.
	CSIMountConfigs []agentsv1alpha1.CSIMountConfig

	// RuntimeURL is the resolved agent-runtime endpoint URL, derived from
	// annotations (AnnotationRuntimeURL > AnnotationEnvdURL) or pod IP.
	RuntimeURL string
}

func main() {
	opts, fs := parseFlags()

	// Show help and exit immediately when no arguments are provided,
	// before entering any business logic to avoid init()-triggered panics.
	if len(os.Args) <= 1 {
		printUsage(fs)
		os.Exit(0)
	}

	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(1)
	}

	if opts.sandboxName == "" {
		fmt.Fprintln(os.Stderr, "Error: --sandbox is required")
		printUsage(fs)
		os.Exit(1)
	}

	// Setup audit log: all subsequent klog output is tee'd to both stderr and the log file.
	auditLogFile, err := setupAuditLog(opts.auditLogDir, opts.sandboxName)
	if err != nil {
		klog.Fatalf("Failed to setup audit log: %v", err)
	}
	defer auditLogFile.Close()

	klog.InfoS("agent-recovery-cli starting",
		"sandbox", opts.sandboxName,
		"namespace", opts.sandboxNamespace,
		"skipInitRuntime", opts.skipInitRuntime,
		"skipCSIMount", opts.skipCSIMount,
		"dryRun", opts.dryRun,
		"auditLog", auditLogFile.Name(),
	)

	// Override KUBECONFIG env if --kubeconfig flag is explicitly provided.
	// Priority: --kubeconfig flag > KUBECONFIG env > in-cluster config > ~/.kube/config
	if opts.kubeconfig != "" {
		if err := os.Setenv("KUBECONFIG", opts.kubeconfig); err != nil {
			klog.Fatalf("Failed to set KUBECONFIG env: %v", err)
		}
		klog.InfoS("Using kubeconfig from flag", "path", opts.kubeconfig)
	}

	// Initialize controller-runtime client
	client, err := initKubeClient(float32(opts.kubeClientQPS), opts.kubeClientBurst)
	if err != nil {
		klog.Fatalf("Failed to initialize Kubernetes client: %v", err)
	}

	ctx := context.Background()

	// ---- Step 1: Fetch the target Sandbox object ----
	sbx := &agentsv1alpha1.Sandbox{}
	if err := client.Get(ctx, ctrlclient.ObjectKey{
		Namespace: opts.sandboxNamespace,
		Name:      opts.sandboxName,
	}, sbx); err != nil {
		klog.Fatalf("Failed to get Sandbox %s/%s: %v", opts.sandboxNamespace, opts.sandboxName, err)
	}
	klog.InfoS("Sandbox loaded",
		"sandbox", klog.KObj(sbx),
		"phase", sbx.Status.Phase,
		"podIP", sbx.Status.PodInfo.PodIP,
	)

	// ---- Step 2: Build recovery plan from annotations ----
	plan, err := buildRecoveryPlan(sbx)
	if err != nil {
		klog.Fatalf("Failed to build recovery plan: %v", err)
	}
	printRecoveryPlan(plan, opts.skipInitRuntime, opts.skipCSIMount)

	if opts.dryRun {
		klog.Info("Dry-run mode enabled, exiting without executing recovery")
		return
	}

	// ---- Step 3: Execute recovery operations ----
	if err := executeRecovery(ctx, client, sbx, plan, opts); err != nil {
		klog.Fatalf("Recovery failed: %v", err)
	}

	klog.Info("Recovery completed successfully")
}

// ---------------------------------------------------------------------------
// Flag parsing
// ---------------------------------------------------------------------------

// parseFlags creates a dedicated pflag.FlagSet and registers only the flags relevant
// to the recovery CLI. A separate FlagSet is used to prevent transitive init() functions
// (from ginkgo, controller packages, etc.) from polluting the help output.
func parseFlags() (*cliOptions, *pflag.FlagSet) {
	opts := &cliOptions{}

	fs := pflag.NewFlagSet("agent-recovery-cli", pflag.ExitOnError)
	fs.StringVar(&opts.sandboxName, "sandbox", "", "Name of the Sandbox to recover (required)")
	fs.StringVar(&opts.sandboxNamespace, "namespace", utils.DefaultSandboxDeployNamespace, "Namespace of the Sandbox")
	fs.BoolVar(&opts.skipInitRuntime, "skip-init-runtime", false, "Skip the re-init runtime step")
	fs.BoolVar(&opts.skipCSIMount, "skip-csi-mount", false, "Skip the CSI volume re-mount step")
	fs.BoolVar(&opts.dryRun, "dry-run", false, "Print recovery plan without executing")
	fs.Float64Var(&opts.kubeClientQPS, "kube-client-qps", defaultKubeClientQPS, "QPS for the Kubernetes API client")
	fs.IntVar(&opts.kubeClientBurst, "kube-client-burst", defaultKubeClientBurst, "Burst for the Kubernetes API client")
	fs.StringVar(&opts.auditLogDir, "audit-log-dir", defaultAuditLogDir, "Directory for audit log files")
	fs.StringVar(&opts.kubeconfig, "kubeconfig", "", "Path to kubeconfig file (defaults to KUBECONFIG env or in-cluster config)")

	// Cherry-pick a minimal set of klog flags to expose. We initialize klog into an
	// isolated FlagSet first, then selectively bridge only the useful flags over.
	klogFs := flag.NewFlagSet("klog", flag.ContinueOnError)
	klog.InitFlags(klogFs)
	klogFs.VisitAll(func(f *flag.Flag) {
		switch f.Name {
		case "v", "logtostderr", "alsologtostderr", "stderrthreshold":
			fs.AddGoFlag(f)
		}
	})

	return opts, fs
}

// ---------------------------------------------------------------------------
// Recovery plan construction
// ---------------------------------------------------------------------------

// buildRecoveryPlan extracts recovery parameters from Sandbox annotations.
// It parses the initRuntime options, CSI mount configurations, and resolves the runtime URL.
// Returns an error if any annotation contains malformed JSON.
func buildRecoveryPlan(sbx *agentsv1alpha1.Sandbox) (*recoveryPlan, error) {
	plan := &recoveryPlan{}
	annotations := sbx.GetAnnotations()

	// Parse InitRuntime options (JSON-encoded InitRuntimeOptions).
	// ReInit is always set to true since this is a recovery operation.
	if raw, ok := annotations[agentsv1alpha1.AnnotationInitRuntimeRequest]; ok && raw != "" {
		var opts config.InitRuntimeOptions
		if err := json.Unmarshal([]byte(raw), &opts); err != nil {
			return nil, fmt.Errorf("failed to unmarshal annotation %s: %w",
				agentsv1alpha1.AnnotationInitRuntimeRequest, err)
		}
		opts.ReInit = true
		plan.InitRuntimeOpts = &opts
	}

	// Parse CSI mount configurations (JSON-encoded []CSIMountConfig).
	if raw, ok := annotations[models.ExtensionKeyClaimWithCSIMount_MountConfig]; ok && raw != "" {
		var cfgs []agentsv1alpha1.CSIMountConfig
		if err := json.Unmarshal([]byte(raw), &cfgs); err != nil {
			return nil, fmt.Errorf("failed to unmarshal annotation %s: %w",
				models.ExtensionKeyClaimWithCSIMount_MountConfig, err)
		}
		plan.CSIMountConfigs = cfgs
	}

	plan.RuntimeURL = resolveRuntimeURL(sbx)
	return plan, nil
}

// resolveRuntimeURL determines the agent-runtime endpoint URL with the following priority:
//  1. AnnotationRuntimeURL annotation
//  2. AnnotationEnvdURL annotation (legacy envd compatibility)
//  3. Derived from PodIP + RuntimePort
func resolveRuntimeURL(sbx *agentsv1alpha1.Sandbox) string {
	annotations := sbx.GetAnnotations()
	if url := annotations[agentsv1alpha1.AnnotationRuntimeURL]; url != "" {
		return url
	}
	if url := annotations[agentsv1alpha1.AnnotationEnvdURL]; url != "" {
		return url
	}
	if ip := sbx.Status.PodInfo.PodIP; ip != "" {
		return fmt.Sprintf("http://%s:%d", ip, consts.RuntimePort)
	}
	return ""
}

// ---------------------------------------------------------------------------
// Recovery plan display
// ---------------------------------------------------------------------------

// printRecoveryPlan logs a human-readable summary of the recovery plan for operator review.
// Skip flags are reflected in the output so operators can confirm what will/won't execute.
func printRecoveryPlan(plan *recoveryPlan, skipInitRuntime, skipCSIMount bool) {
	klog.Info("========== Recovery Plan ==========")
	klog.InfoS("Runtime URL", "url", plan.RuntimeURL)

	// InitRuntime status
	switch {
	case plan.InitRuntimeOpts == nil:
		klog.Info("[N/A] InitRuntime: annotation not found, skipping")
	case skipInitRuntime:
		klog.Info("[SKIP] InitRuntime: --skip-init-runtime is set")
	default:
		klog.InfoS("[EXEC] InitRuntime",
			"envVarCount", len(plan.InitRuntimeOpts.EnvVars),
			"hasAccessToken", plan.InitRuntimeOpts.AccessToken != "",
			"reInit", plan.InitRuntimeOpts.ReInit,
		)
	}

	// CSI mount status
	switch {
	case len(plan.CSIMountConfigs) == 0:
		klog.Info("[N/A] CSI Mount: annotation not found, skipping")
	case skipCSIMount:
		klog.Info("[SKIP] CSI Mount: --skip-csi-mount is set")
	default:
		for i, cfg := range plan.CSIMountConfigs {
			klog.InfoS("[EXEC] CSI Mount config",
				"index", i,
				"pvName", cfg.PvName,
				"mountPath", cfg.MountPath,
				"subPath", cfg.SubPath,
				"readOnly", cfg.ReadOnly,
			)
		}
	}
	klog.Info("====================================")
}

// ---------------------------------------------------------------------------
// Recovery execution
// ---------------------------------------------------------------------------

// executeRecovery orchestrates the two recovery operations in sequence:
//  1. Re-initialize the sandbox runtime via HTTP POST to /init
//  2. Re-mount CSI volumes concurrently via connectrpc calls to the sandbox
//
// Each step respects the corresponding skip flag in cliOptions.
func executeRecovery(ctx context.Context, kubeClient ctrlclient.Client,
	sbx *agentsv1alpha1.Sandbox, plan *recoveryPlan, opts *cliOptions) error {

	if plan.RuntimeURL == "" {
		return fmt.Errorf("cannot determine runtime URL for Sandbox %s/%s", sbx.Namespace, sbx.Name)
	}

	// ---- initRuntime ----
	if !opts.skipInitRuntime && plan.InitRuntimeOpts != nil {
		klog.InfoS("Starting initRuntime recovery", "url", plan.RuntimeURL)
		if err := doInitRuntime(ctx, plan.RuntimeURL, *plan.InitRuntimeOpts); err != nil {
			return fmt.Errorf("initRuntime recovery failed: %w", err)
		}
		klog.Info("initRuntime recovery completed")
	}

	// ---- CSI mount ----
	if !opts.skipCSIMount && len(plan.CSIMountConfigs) > 0 {
		klog.InfoS("Starting CSI mount recovery", "volumeCount", len(plan.CSIMountConfigs))
		if err := doCSIMountRecovery(ctx, kubeClient, sbx, plan.CSIMountConfigs); err != nil {
			return fmt.Errorf("CSI mount recovery failed: %w", err)
		}
		klog.Info("CSI mount recovery completed")
	}

	return nil
}

// doInitRuntime sends the init request to the sandbox runtime, mirroring the
// initRuntime function in pkg/sandbox-manager/infra/sandboxcr/claim.go.
//
// When ReInit is true and the runtime responds with 401 (Unauthorized), the call
// is treated as successful — the sandbox was already initialized with an access token.
func doInitRuntime(ctx context.Context, runtimeURL string, opts config.InitRuntimeOptions) error {
	body, err := json.Marshal(opts)
	if err != nil {
		return fmt.Errorf("failed to marshal init runtime options: %w", err)
	}

	endpoint := runtimeURL + "/init"
	klog.InfoS("Sending initRuntime request", "endpoint", endpoint, "reInit", opts.ReInit)

	reqCtx, cancel := context.WithTimeout(ctx, initRuntimeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create HTTP request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP request to %s failed: %w", endpoint, err)
	}
	defer func() {
		// Drain and close the body to enable connection reuse.
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	// 401 in ReInit mode means the sandbox is already initialized with an access token.
	if resp.StatusCode == http.StatusUnauthorized && opts.ReInit {
		klog.InfoS("initRuntime returned 401, treated as success (ReInit mode)", "endpoint", endpoint)
		return nil
	}

	if resp.StatusCode >= http.StatusMultipleChoices {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("initRuntime returned HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	klog.InfoS("initRuntime succeeded", "statusCode", resp.StatusCode)
	return nil
}

// doCSIMountRecovery re-mounts all CSI volumes concurrently. Each volume is processed
// in its own goroutine. Errors are collected via a buffered channel; the first error
// encountered is returned to the caller.
func doCSIMountRecovery(ctx context.Context, kubeClient ctrlclient.Client,
	sbx *agentsv1alpha1.Sandbox, mountConfigs []agentsv1alpha1.CSIMountConfig) error {

	// NOTE: The systemNamespace for CSIMountHandler must be the fixed system namespace
	// (sandbox-system) where CSI secrets reside, NOT the sandbox's own namespace.
	// PV's NodePublishSecretRef.Namespace is always sandbox-system regardless of
	// which namespace the Sandbox CR is deployed in.
	storageRegistry := storages.NewStorageProvider()
	csiHandler := csimountutils.NewCSIMountHandler(kubeClient, kubeClient, storageRegistry, utils.DefaultSandboxDeployNamespace)
	sandboxWrapper := sandboxcr.AsSandbox(sbx, nil)

	var wg sync.WaitGroup
	errCh := make(chan error, len(mountConfigs))

	wg.Add(len(mountConfigs))
	for i, cfg := range mountConfigs {
		go func(index int, mc agentsv1alpha1.CSIMountConfig) {
			defer wg.Done()

			klog.InfoS("Processing CSI mount",
				"index", index, "pvName", mc.PvName,
				"mountPath", mc.MountPath, "subPath", mc.SubPath,
			)

			driverName, csiReqRaw, err := csiHandler.CSIMountOptionsConfig(ctx, mc)
			if err != nil {
				errCh <- fmt.Errorf("[%d] failed to generate CSI mount options for pv=%s: %w", index, mc.PvName, err)
				return
			}

			if err := sandboxWrapper.CSIMount(ctx, driverName, csiReqRaw); err != nil {
				errCh <- fmt.Errorf("[%d] CSI mount failed for pv=%s, path=%s: %w", index, mc.PvName, mc.MountPath, err)
				return
			}

			klog.InfoS("CSI mount succeeded", "index", index, "pvName", mc.PvName, "mountPath", mc.MountPath)
		}(i, cfg)
	}

	wg.Wait()
	close(errCh)

	if firstErr := <-errCh; firstErr != nil {
		return firstErr
	}
	return nil
}

// ---------------------------------------------------------------------------
// Kubernetes client initialization
// ---------------------------------------------------------------------------

// initKubeClient creates a controller-runtime client using the provided QPS and burst settings.
// It supports in-cluster config, KUBECONFIG environment variable, and --kubeconfig flag.
func initKubeClient(qps float32, burst int) (ctrlclient.Client, error) {
	restConfig, err := buildRestConfig(qps, burst)
	if err != nil {
		return nil, fmt.Errorf("failed to build REST config: %w", err)
	}

	// Setup scheme
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(agentsv1alpha1.AddToScheme(scheme))

	// Create controller-runtime client
	kubeClient, err := ctrlclient.New(restConfig, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create controller-runtime client: %w", err)
	}

	klog.InfoS("Kubernetes client initialized", "qps", qps, "burst", burst)
	return kubeClient, nil
}

// buildRestConfig creates a REST config with the following priority:
//  1. In-cluster config (if running inside a Pod)
//  2. KUBECONFIG environment variable
//  3. Default kubeconfig path (~/.kube/config)
func buildRestConfig(qps float32, burst int) (*rest.Config, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		// Fall back to kubeconfig file if not running in cluster
		var kubeconfig string

		// Check if kubeconfig is set in environment variable
		if kubeconfigEnv := os.Getenv("KUBECONFIG"); kubeconfigEnv != "" {
			kubeconfig = kubeconfigEnv
		} else {
			// Use default kubeconfig path
			if home, err := os.UserHomeDir(); err == nil && home != "" {
				kubeconfig = filepath.Join(home, ".kube", "config")
			}
		}

		if kubeconfig == "" {
			return nil, fmt.Errorf("cannot find kubeconfig: not in cluster and no kubeconfig available")
		}

		// Use the current context in kubeconfig
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to build config from kubeconfig %s: %w", kubeconfig, err)
		}
	}

	// Configure rate limiter
	config.QPS = qps
	config.Burst = burst

	// Override with environment variables if set (for backward compatibility)
	if qpsStr := os.Getenv("KUBE_CLIENT_QPS"); qpsStr != "" {
		if qpsEnv, err := strconv.ParseFloat(qpsStr, 32); err == nil {
			config.QPS = float32(qpsEnv)
		}
	}
	if burstStr := os.Getenv("KUBE_CLIENT_BURST"); burstStr != "" {
		if burstEnv, err := strconv.Atoi(burstStr); err == nil {
			config.Burst = burstEnv
		}
	}

	return config, nil
}

// ---------------------------------------------------------------------------
// Audit log setup
// ---------------------------------------------------------------------------

// setupAuditLog creates a timestamped audit log file and configures klog to tee output
// to both stderr and the file. The file name embeds the Sandbox name and execution
// timestamp for easy post-incident retrieval.
//
// Example: /var/log/agent-recovery/recovery-my-sandbox-20260425-143022.log
func setupAuditLog(logDir, sandboxName string) (*os.File, error) {
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create audit log directory %s: %w", logDir, err)
	}

	timestamp := time.Now().Format("20060102-150405")
	logPath := filepath.Join(logDir, fmt.Sprintf("recovery-%s-%s.log", sandboxName, timestamp))

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open audit log file %s: %w", logPath, err)
	}

	// Tee klog output to both stderr (for live viewing) and the audit log file.
	klog.SetOutput(io.MultiWriter(os.Stderr, logFile))
	return logFile, nil
}

// ---------------------------------------------------------------------------
// Usage / help
// ---------------------------------------------------------------------------

// printUsage outputs a clean, self-contained help message. It is deliberately kept
// separate from pflag's default usage to provide a professional CLI experience.
func printUsage(fs *pflag.FlagSet) {
	fmt.Fprintf(os.Stderr, `agent-recovery-cli — Sandbox recovery tool for agent-sandbox-controller

Description:
  Re-executes initRuntime and/or CSI mount operations for a given Sandbox.
  Designed to run as an ephemeral container attached to the controller Pod,
  sharing its RBAC permissions and kubeconfig.

Usage:
  agent-recovery-cli --sandbox <name> [flags]

Examples:
  # Dry-run to inspect the recovery plan
  agent-recovery-cli --sandbox my-sandbox --dry-run

  # Re-init runtime only (skip CSI mounts)
  agent-recovery-cli --sandbox my-sandbox --skip-csi-mount

  # Full recovery with explicit kubeconfig
  agent-recovery-cli --sandbox my-sandbox --kubeconfig /var/.kube/config

Flags:
`)
	fs.PrintDefaults()
}
