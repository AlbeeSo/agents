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

package tracing

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/trace"
	"github.com/openkruise/agents/pkg/utils"
)

// Phase 字符串字面量常量，避免反向依赖 controller 包。
const (
	phaseAcsCreatePod        trace.Phase = "ACS-Create-Pod"
	phaseAcsDeletePod        trace.Phase = "ACS-Delete-Pod"
	phaseAcsPausePod         trace.Phase = "ACS-Pause-Pod"
	phaseAcsResumePod        trace.Phase = "ACS-Resume-Pod"
	phaseAcsPatch            trace.Phase = "ACS-Patch"
	phaseAcsAgentRuntimeInit trace.Phase = "ACS-Agent-Runtime-Init"
)

func TestGenerateSpanID(t *testing.T) {
	tests := []struct {
		name        string
		expectError string
	}{
		{
			name:        "generates 16-char hex string",
			expectError: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := generateSpanID()
			assert.Equal(t, 16, len(id), "spanID should be 16 characters long")

			// Verify it's valid hex
			for _, c := range id {
				assert.True(t, (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'),
					"spanID should only contain hex characters, got: %c", c)
			}

			// Verify uniqueness
			id2 := generateSpanID()
			assert.NotEqual(t, id, id2, "two consecutive spanIDs should be different")
		})
	}
}

func TestClassifyError(t *testing.T) {
	tests := []struct {
		name           string
		err            error
		expectedResult string
		expectError    string
	}{
		{
			name:           "nil error returns empty string",
			err:            nil,
			expectedResult: "",
			expectError:    "",
		},
		{
			name: "NotFound error returns NotFound",
			err: errors.NewNotFound(schema.GroupResource{
				Group:    "apps",
				Resource: "pods",
			}, "test-pod"),
			expectedResult: "NotFound",
			expectError:    "",
		},
		{
			name: "Conflict error returns Conflict",
			err: errors.NewConflict(schema.GroupResource{
				Group:    "apps",
				Resource: "pods",
			}, "test-pod", fmt.Errorf("conflict")),
			expectedResult: "Conflict",
			expectError:    "",
		},
		{
			name:           "Timeout error returns Timeout",
			err:            errors.NewTimeoutError("timed out", 30),
			expectedResult: "Timeout",
			expectError:    "",
		},
		{
			name: "ServerTimeout error returns Timeout",
			err: errors.NewServerTimeout(schema.GroupResource{
				Group:    "apps",
				Resource: "pods",
			}, "get", 30),
			expectedResult: "Timeout",
			expectError:    "",
		},
		{
			name: "AlreadyExists error returns AlreadyExists",
			err: errors.NewAlreadyExists(schema.GroupResource{
				Group:    "apps",
				Resource: "pods",
			}, "test-pod"),
			expectedResult: "AlreadyExists",
			expectError:    "",
		},
		{
			name:           "generic error returns error message",
			err:            fmt.Errorf("some unknown error"),
			expectedResult: "some unknown error",
			expectError:    "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := classifyError(tt.err)
			assert.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestExtractPodInfo(t *testing.T) {
	testTime := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

	tests := []struct {
		name                    string
		obj                     interface{}
		expectedPodUID          string
		expectedInstanceID      string
		expectedPodCreationTime time.Time
		expectError             string
	}{
		{
			name:                    "nil object returns empty values",
			obj:                     nil,
			expectedPodUID:          "",
			expectedInstanceID:      "",
			expectedPodCreationTime: time.Time{},
			expectError:             "",
		},
		{
			name: "pod with alibabacloud annotations extracts instance id",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-123"),
					CreationTimestamp: metav1.Time{Time: testTime},
					Annotations: map[string]string{
						"alibabacloud.com/instance-id": "inst-001",
					},
				},
			},
			expectedPodUID:          "pod-uid-123",
			expectedInstanceID:      "inst-001",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name: "pod with ECI annotations extracts ECI instance id",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-456"),
					CreationTimestamp: metav1.Time{Time: testTime},
					Annotations: map[string]string{
						"k8s.aliyun.com/eci-instance-id": "eci-inst-001",
					},
				},
			},
			expectedPodUID:          "pod-uid-456",
			expectedInstanceID:      "eci-inst-001",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name: "alibabacloud instance id takes priority over ECI",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-789"),
					CreationTimestamp: metav1.Time{Time: testTime},
					Annotations: map[string]string{
						"alibabacloud.com/instance-id":   "ali-inst",
						"k8s.aliyun.com/eci-instance-id": "eci-inst",
					},
				},
			},
			expectedPodUID:          "pod-uid-789",
			expectedInstanceID:      "ali-inst",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name: "pod with no annotations returns empty IDs",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-empty"),
					CreationTimestamp: metav1.Time{Time: testTime},
				},
			},
			expectedPodUID:          "pod-uid-empty",
			expectedInstanceID:      "",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name: "sandbox object extracts instance id from status",
			obj: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("sandbox-uid-001"),
					CreationTimestamp: metav1.Time{Time: testTime},
				},
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{
							utils.PodAnnotationAcsInstanceId: "sbx-inst-001",
						},
					},
				},
			},
			expectedPodUID:          "sandbox-uid-001",
			expectedInstanceID:      "sbx-inst-001",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name: "sandbox with nil PodInfo annotations returns empty IDs",
			obj: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("sandbox-uid-002"),
					CreationTimestamp: metav1.Time{Time: testTime},
				},
				Status: agentsv1alpha1.SandboxStatus{},
			},
			expectedPodUID:          "sandbox-uid-002",
			expectedInstanceID:      "",
			expectedPodCreationTime: testTime,
			expectError:             "",
		},
		{
			name:                    "unsupported type returns empty values",
			obj:                     "not-a-pod-or-sandbox",
			expectedPodUID:          "",
			expectedInstanceID:      "",
			expectedPodCreationTime: time.Time{},
			expectError:             "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podUID, instanceID, podCreationTime := extractPodInfo(tt.obj)
			assert.Equal(t, tt.expectedPodUID, podUID)
			assert.Equal(t, tt.expectedInstanceID, instanceID)
			assert.Equal(t, tt.expectedPodCreationTime, podCreationTime)
		})
	}
}

func TestGetTraceFilePath(t *testing.T) {
	tests := []struct {
		name           string
		envValue       string
		expectedResult string
		expectError    string
	}{
		{
			name:           "no env var returns default path",
			envValue:       "",
			expectedResult: defaultTraceLogFile,
			expectError:    "",
		},
		{
			name:           "env var set returns custom path",
			envValue:       "/tmp/custom-trace.log",
			expectedResult: "/tmp/custom-trace.log",
			expectError:    "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.envValue != "" {
				t.Setenv("SANDBOX_TRACE_LOG_FILE", tt.envValue)
			} else {
				t.Setenv("SANDBOX_TRACE_LOG_FILE", "")
			}
			result := getTraceFilePath()
			assert.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestWriteTraceToFile(t *testing.T) {
	tests := []struct {
		name        string
		jsonData    []byte
		expectError string
	}{
		{
			name:        "writes JSON data to file",
			jsonData:    []byte(`{"traceId":"abc","spanId":"def"}`),
			expectError: "",
		},
		{
			name:        "writes empty JSON to file",
			jsonData:    []byte(`{}`),
			expectError: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Reset the sync.Once and file for each test
			tmpDir := t.TempDir()
			tmpFile := filepath.Join(tmpDir, "trace.log")
			t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)

			// Reset global state for testing
			traceFileOnce = sync.Once{}
			traceLogger = nil
			initTraceFile()

			writeTraceToFile(tt.jsonData)

			// Verify file contents
			content, err := os.ReadFile(tmpFile)
			assert.NoError(t, err)
			assert.Contains(t, string(content), string(tt.jsonData))
			// Verify JSONL format (ends with newline)
			assert.True(t, len(content) > 0 && content[len(content)-1] == '\n',
				"trace log should end with newline")
		})
	}
}

func TestTraceLog(t *testing.T) {
	tests := []struct {
		name        string
		phase       trace.Phase
		startTime   time.Time
		success     bool
		errCode     string
		obj         interface{}
		expectError string
		expectEmpty bool // when true, the trace file is expected to have no output (early return)
		validate    func(t *testing.T, entry traceLogEntry)
	}{
		{
			name:      "successful operation with Pod object",
			phase:     phaseAcsCreatePod,
			startTime: time.Now().Add(-100 * time.Millisecond),
			success:   true,
			errCode:   "",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
					CreationTimestamp: metav1.Now(),
					Annotations: map[string]string{
						"alibabacloud.com/instance-id": "i-test123",
					},
				},
			},
			expectError: "",
			validate: func(t *testing.T, entry traceLogEntry) {
				assert.Equal(t, "success", entry.Status)
				assert.Equal(t, "", entry.ErrorCode)
				assert.Equal(t, "ACS-Create-Pod", entry.Attributes.K8sLifecycleOperation)
				assert.Equal(t, "aaaaaaaabbbbccccddddeeeeeeeeeeee", entry.TraceID)
				assert.Equal(t, "HandleResource", entry.Name)
				assert.Equal(t, "INTERNAL", entry.Kind)
				assert.Equal(t, "sandbox-controller", entry.Module)
				assert.Equal(t, "i-test123", entry.Attributes.K8sResourceID)
				assert.True(t, entry.CostTime >= 0)
			},
		},
		{
			name:      "failed operation with error code",
			phase:     phaseAcsDeletePod,
			startTime: time.Now().Add(-50 * time.Millisecond),
			success:   false,
			errCode:   "Conflict",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID: types.UID("11111111-2222-3333-4444-555555555555"),
				},
			},
			expectError: "",
			validate: func(t *testing.T, entry traceLogEntry) {
				assert.Equal(t, "error", entry.Status)
				assert.Equal(t, "Conflict", entry.ErrorCode)
				assert.Equal(t, "ACS-Delete-Pod", entry.Attributes.K8sLifecycleOperation)
				assert.Equal(t, "11111111222233334444555555555555", entry.TraceID)
			},
		},
		{
			name:        "nil object skips trace output (no UID)",
			phase:       "ACS-Some-Phase",
			startTime:   time.Now(),
			success:     true,
			errCode:     "",
			obj:         nil,
			expectEmpty: true,
			expectError: "",
		},
		{
			name:      "pod with creation time records podCreationTime",
			phase:     phaseAcsResumePod,
			startTime: time.Now().Add(-200 * time.Millisecond),
			success:   true,
			errCode:   "",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("abcdef12-3456-7890-abcd-ef1234567890"),
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)},
				},
			},
			expectError: "",
			validate: func(t *testing.T, entry traceLogEntry) {
				assert.NotEmpty(t, entry.PodCreationTime)
				assert.Equal(t, "2026-01-10T08:00:00Z", entry.PodCreationTime)
				assert.Equal(t, "ACS-Resume-Pod", entry.Attributes.K8sLifecycleOperation)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup: redirect trace file to temp file
			tmpDir := t.TempDir()
			tmpFile := filepath.Join(tmpDir, "trace.log")
			t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)
			traceFileOnce = sync.Once{}
			traceLogger = nil
			initTraceFile()

			ctx := context.Background()
			traceLog(ctx, tt.phase, tt.startTime, tt.success, tt.errCode, tt.obj)

			content, err := os.ReadFile(tmpFile)
			assert.NoError(t, err)

			if tt.expectEmpty {
				assert.Empty(t, content, "trace file should be empty for early-return case")
				return
			}

			// Read and validate the output
			assert.True(t, len(content) > 0, "trace file should not be empty")

			var entry traceLogEntry
			err = json.Unmarshal(content[:len(content)-1], &entry) // trim trailing newline
			assert.NoError(t, err, "trace log should be valid JSON")

			// Common validations
			assert.NotEmpty(t, entry.SpanID)
			assert.Equal(t, 16, len(entry.SpanID))
			assert.NotEmpty(t, entry.StartTime)
			assert.NotEmpty(t, entry.EndTime)

			if tt.validate != nil {
				tt.validate(t, entry)
			}
		})
	}
}

func TestTraceLog_ClusterIDFromEnv(t *testing.T) {
	tests := []struct {
		name            string
		clusterIDEnv    string
		expectedCluster string
		expectError     string
	}{
		{
			name:            "CLUSTER_ID env is set",
			clusterIDEnv:    "cluster-abc-123",
			expectedCluster: "cluster-abc-123",
			expectError:     "",
		},
		{
			name:            "CLUSTER_ID env is empty",
			clusterIDEnv:    "",
			expectedCluster: "",
			expectError:     "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			tmpFile := filepath.Join(tmpDir, "trace.log")
			t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)
			t.Setenv("CLUSTER_ID", tt.clusterIDEnv)
			traceFileOnce = sync.Once{}
			traceLogger = nil
			initTraceFile()

			ctx := context.Background()
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID: types.UID("test-uid"),
				},
			}
			traceLog(ctx, phaseAcsCreatePod, time.Now(), true, "", pod)

			content, err := os.ReadFile(tmpFile)
			assert.NoError(t, err)

			var entry traceLogEntry
			err = json.Unmarshal(content[:len(content)-1], &entry)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedCluster, entry.Attributes.K8sClusterID)
		})
	}
}

func TestWriteTraceToFile_ConcurrentWrites(t *testing.T) {
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "trace.log")
	t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)
	traceFileOnce = sync.Once{}
	traceLogger = nil
	initTraceFile()

	// Write concurrently to ensure thread safety
	var wg sync.WaitGroup
	numWriters := 10
	wg.Add(numWriters)

	for i := 0; i < numWriters; i++ {
		go func(idx int) {
			defer wg.Done()
			data := []byte(fmt.Sprintf(`{"writer":%d}`, idx))
			writeTraceToFile(data)
		}(i)
	}
	wg.Wait()

	// Verify all writes completed
	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	lines := 0
	for _, b := range content {
		if b == '\n' {
			lines++
		}
	}
	assert.Equal(t, numWriters, lines, "should have exactly %d lines", numWriters)
}

func TestInitTraceFile_CreatesDirectory(t *testing.T) {
	tmpDir := t.TempDir()
	nestedDir := filepath.Join(tmpDir, "sub", "dir")
	tmpFile := filepath.Join(nestedDir, "trace.log")
	t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)
	traceFileOnce = sync.Once{}
	traceLogger = nil

	initTraceFile()

	// Verify directory was created
	_, err := os.Stat(nestedDir)
	assert.NoError(t, err, "nested directory should be created")

	// Verify file was created
	_, err = os.Stat(tmpFile)
	assert.NoError(t, err, "trace file should be created")
}

func TestSetModuleName(t *testing.T) {
	tests := []struct {
		name           string
		input          string
		expectedModule string
	}{
		{
			name:           "empty input keeps default",
			input:          "",
			expectedModule: defaultModuleName,
		},
		{
			name:           "non-empty input overrides module",
			input:          "custom-controller",
			expectedModule: "custom-controller",
		},
	}

	original := moduleName
	t.Cleanup(func() { moduleName = original })

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			moduleName = defaultModuleName
			SetModuleName(tt.input)
			assert.Equal(t, tt.expectedModule, moduleName)
		})
	}
}

// TestTraceOutput_Visual simulates a realistic sandbox lifecycle with trace logging.
// It models the full journey: Pod creation → running → pause → delete → resume (recreate) → upgrade → terminate.
// Run with: go test ./pkg/utils/tracing/ -run TestTraceOutput_Visual -v
func TestTraceOutput_Visual(t *testing.T) {
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "trace.log")
	t.Setenv("SANDBOX_TRACE_LOG_FILE", tmpFile)
	t.Setenv("CLUSTER_ID", "c-2ze8f4g6h7j9k0l1m2n3")
	traceFileOnce = sync.Once{}
	traceLogger = nil
	initTraceFile()

	ctx := context.Background()
	// Simulate Pod created 8 seconds ago, matching real-world startup latency
	podCreationTime := time.Now().Add(-8 * time.Second)

	// --- Realistic K8s objects ---

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "my-agent-sandbox-7b8d9f",
			Namespace:         "sandbox-system",
			UID:               types.UID("f47ac10b-58cc-4372-a567-0e02b2c3d479"),
			CreationTimestamp: metav1.Time{Time: podCreationTime},
			Annotations: map[string]string{
				"alibabacloud.com/instance-id": "acs-j6c8e9f0g1h2i3j4k5l6",
				"alibabacloud.com/request-id":  "E4A6B208-B93F-56D7-A9E3-F2C1D0E5A7B9",
			},
		},
	}

	sandbox := &agentsv1alpha1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "my-agent-sandbox-7b8d9f",
			Namespace:         "sandbox-system",
			UID:               types.UID("f47ac10b-58cc-4372-a567-0e02b2c3d479"),
			CreationTimestamp: metav1.Time{Time: podCreationTime.Add(-2 * time.Second)},
		},
		Status: agentsv1alpha1.SandboxStatus{
			PodInfo: agentsv1alpha1.PodInfo{
				Annotations: map[string]string{
					utils.PodAnnotationAcsInstanceId: "acs-j6c8e9f0g1h2i3j4k5l6",
				},
			},
		},
	}

	// --- Simulate a realistic sandbox lifecycle ---
	scenarios := []struct {
		name  string
		phase trace.Phase
		delay time.Duration
		obj   interface{}
		ok    bool
		code  string
	}{
		// Phase 1: Pod creation
		{"Create Pod for new sandbox", phaseAcsCreatePod, 150 * time.Millisecond, pod, true, ""},

		// Phase 2: Hibernation - annotate then delete
		{"Patch pause annotation on pod", phaseAcsPausePod, 28 * time.Millisecond, pod, true, ""},
		{"Patch reserve-instance annotation", phaseAcsPatch, 32 * time.Millisecond, pod, true, ""},
		{"Delete pod for hibernation", phaseAcsDeletePod, 65 * time.Millisecond, pod, true, ""},

		// Phase 3: Resume from deep sleep
		{"Recreate pod for resume", phaseAcsCreatePod, 180 * time.Millisecond, pod, true, ""},
		{"Remove paused annotation", phaseAcsPatch, 22 * time.Millisecond, pod, true, ""},
		{"Resume pod (patch status)", phaseAcsResumePod, 210 * time.Millisecond, pod, true, ""},
		{"Post-resume init (runtime+CSI)", phaseAcsAgentRuntimeInit, 95 * time.Millisecond, sandbox, true, ""},

		// Phase 4: Post-upgrade runtime re-init
		{"Post-upgrade init", phaseAcsAgentRuntimeInit, 78 * time.Millisecond, sandbox, true, ""},

		// Phase 5: Termination
		{"Patch sandbox finalizer", phaseAcsPatch, 18 * time.Millisecond, sandbox, true, ""},
		{"Delete pod (already gone)", phaseAcsDeletePod, 12 * time.Millisecond, pod, true, ""},
	}

	for _, s := range scenarios {
		startTime := time.Now()
		time.Sleep(s.delay)
		traceLog(ctx, s.phase, startTime, s.ok, s.code, s.obj)
	}

	// Lifecycle milestone: record Pod entering Running state, using Pod creation time as start.
	_, _, milestoneStart := extractPodInfo(pod)
	if milestoneStart.IsZero() {
		milestoneStart = time.Now()
	}
	traceLog(ctx, "ACS-Pod-Running", milestoneStart, true, "", pod)

	// --- Read and display trace entries ---
	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	t.Logf("\n")
	t.Logf("=================================================================================")
	t.Logf("  Sandbox Lifecycle Trace Log  (%d entries)", len(lines))
	t.Logf("  Cluster: %s    Sandbox: %s/%s", "c-2ze8f4g6h7j9k0l1m2n3", "sandbox-system", "my-agent-sandbox-7b8d9f")
	t.Logf("=================================================================================")
	t.Logf("  %-4s %-32s %-10s %8s  %-8s %s", "#", "PHASE", "OPERATION", "COST(ms)", "STATUS", "ERROR")
	t.Logf("  %s", strings.Repeat("-", 95))

	for i, line := range lines {
		var entry traceLogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Logf("  [%d] parse error: %s", i, line)
			continue
		}
		icon := "\u2705"
		if entry.Status == "error" {
			icon = "\u274C"
		}
		// Infer the phase name from scenario (use traceID prefix as resource hint)
		resourceHint := entry.TraceID[:8] + "..."
		t.Logf("%s %-4d %-32s %-10s %8d  %-8s %s",
			icon, i+1, resourceHint, entry.Attributes.K8sLifecycleOperation,
			entry.CostTime, entry.Status, entry.ErrorCode)
	}

	t.Logf("  %s", strings.Repeat("-", 95))

	// Full JSON of first entry for reference
	t.Logf("\n  Sample JSON (entry #1):")
	var pretty map[string]interface{}
	_ = json.Unmarshal([]byte(lines[0]), &pretty)
	prettyJSON, _ := json.MarshalIndent(pretty, "  ", "  ")
	t.Logf("%s", string(prettyJSON))
	t.Logf("=================================================================================")
}
