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
	featuregatetesting "k8s.io/component-base/featuregate/testing"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

// Phase 字符串常量，避免反向依赖 controller 包。
const (
	phaseAcsCreatePod        = "ACS-Create-Pod"
	phaseAcsDeletePod        = "ACS-Delete-Pod"
	phaseAcsPausePod         = "ACS-Pause-Pod"
	phaseAcsResumePod        = "ACS-Resume-Pod"
	phaseAcsPatch            = "ACS-Patch"
	phaseAcsAgentRuntimeInit = "ACS-Agent-Runtime-Init"

	// testModule 为单测中传入 traceLog/TraceOperation 的模块名。
	testModule = "sandbox-controller"
)

// resetTraceState resets the global tracing state for test isolation.
// Must be called with the feature gate already enabled if file output is expected.
func resetTraceState(t *testing.T) {
	traceFileOnce = sync.Once{}
	traceLogger = nil
	clusterID = ""
}

// setupTraceFile enables the feature gate, resets state, and initializes
// the trace file to a temp directory. Returns the path of the trace log file.
func setupTraceFile(t *testing.T) string {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.SandboxTraceLogGate, true)
	resetTraceState(t)
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "trace.log")
	t.Setenv(envTraceLogFile, tmpFile)
	t.Setenv(envClusterID, "test-cluster")
	InitTraceFile()
	return tmpFile
}

// --- Unit Tests ---

func TestGenerateSpanID(t *testing.T) {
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
}

func TestClassifyError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected string
	}{
		{"nil error", nil, ""},
		{"NotFound", errors.NewNotFound(schema.GroupResource{Resource: "pods"}, "test-pod"), "NotFound"},
		{"Conflict", errors.NewConflict(schema.GroupResource{Resource: "pods"}, "test-pod", fmt.Errorf("conflict")), "Conflict"},
		{"Timeout", errors.NewTimeoutError("timed out", 30), "Timeout"},
		{"ServerTimeout", errors.NewServerTimeout(schema.GroupResource{Resource: "pods"}, "get", 30), "Timeout"},
		{"AlreadyExists", errors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, "test-pod"), "AlreadyExists"},
		{"generic error", fmt.Errorf("some unknown error"), "some unknown error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := classifyError(tt.err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestClassifyError_Truncation(t *testing.T) {
	// Generate an error message longer than maxErrorCodeLen (256)
	longMsg := strings.Repeat("x", 300)
	err := fmt.Errorf("%s", longMsg)
	result := classifyError(err)
	assert.Equal(t, maxErrorCodeLen, len(result), "should truncate to maxErrorCodeLen")
	assert.Equal(t, longMsg[:maxErrorCodeLen], result)
}

func TestExtractPodInfo(t *testing.T) {
	testTime := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

	tests := []struct {
		name                    string
		obj                     interface{}
		expectedPodUID          string
		expectedInstanceID      string
		expectedPodCreationTime time.Time
	}{
		{
			name:                    "nil object returns empty values",
			obj:                     nil,
			expectedPodUID:          "",
			expectedInstanceID:      "",
			expectedPodCreationTime: time.Time{},
		},
		{
			name: "pod with alibabacloud annotations",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-123"),
					CreationTimestamp: metav1.Time{Time: testTime},
					Annotations:       map[string]string{"alibabacloud.com/instance-id": "inst-001"},
				},
			},
			expectedPodUID:          "pod-uid-123",
			expectedInstanceID:      "inst-001",
			expectedPodCreationTime: testTime,
		},
		{
			name: "pod with ECI annotations (fallback)",
			obj: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("pod-uid-456"),
					CreationTimestamp: metav1.Time{Time: testTime},
					Annotations:       map[string]string{"k8s.aliyun.com/eci-instance-id": "eci-inst-001"},
				},
			},
			expectedPodUID:          "pod-uid-456",
			expectedInstanceID:      "eci-inst-001",
			expectedPodCreationTime: testTime,
		},
		{
			name: "alibabacloud takes priority over ECI",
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
		},
		{
			name: "sandbox object extracts from status",
			obj: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					UID:               types.UID("sandbox-uid-001"),
					CreationTimestamp: metav1.Time{Time: testTime},
				},
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{utils.PodAnnotationAcsInstanceId: "sbx-inst-001"},
					},
				},
			},
			expectedPodUID:          "sandbox-uid-001",
			expectedInstanceID:      "sbx-inst-001",
			expectedPodCreationTime: testTime,
		},
		{
			name:                    "unsupported type returns empty",
			obj:                     "not-a-pod",
			expectedPodUID:          "",
			expectedInstanceID:      "",
			expectedPodCreationTime: time.Time{},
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
	t.Run("default path when env unset", func(t *testing.T) {
		t.Setenv(envTraceLogFile, "")
		assert.Equal(t, defaultTraceLogFile, getTraceFilePath())
	})
	t.Run("custom path from env", func(t *testing.T) {
		t.Setenv(envTraceLogFile, "/tmp/custom-trace.log")
		assert.Equal(t, "/tmp/custom-trace.log", getTraceFilePath())
	})
}

func TestGetEnvInt64(t *testing.T) {
	t.Run("returns default when unset", func(t *testing.T) {
		t.Setenv("TEST_INT_KEY", "")
		assert.Equal(t, int64(42), getEnvInt64("TEST_INT_KEY", 42))
	})
	t.Run("parses valid int", func(t *testing.T) {
		t.Setenv("TEST_INT_KEY", "200")
		assert.Equal(t, int64(200), getEnvInt64("TEST_INT_KEY", 42))
	})
	t.Run("returns default for invalid value", func(t *testing.T) {
		t.Setenv("TEST_INT_KEY", "abc")
		assert.Equal(t, int64(42), getEnvInt64("TEST_INT_KEY", 42))
	})
	t.Run("returns default for zero value", func(t *testing.T) {
		t.Setenv("TEST_INT_KEY", "0")
		assert.Equal(t, int64(42), getEnvInt64("TEST_INT_KEY", 42))
	})
	t.Run("returns default for negative value", func(t *testing.T) {
		t.Setenv("TEST_INT_KEY", "-5")
		assert.Equal(t, int64(42), getEnvInt64("TEST_INT_KEY", 42))
	})
}

// --- InitTraceFile Tests ---

func TestInitTraceFile_CreatesDirectory(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.SandboxTraceLogGate, true)
	resetTraceState(t)

	tmpDir := t.TempDir()
	nestedDir := filepath.Join(tmpDir, "sub", "dir")
	tmpFile := filepath.Join(nestedDir, "trace.log")
	t.Setenv(envTraceLogFile, tmpFile)
	t.Setenv(envClusterID, "c-123")

	InitTraceFile()

	_, err := os.Stat(nestedDir)
	assert.NoError(t, err, "nested directory should be created")
	_, err = os.Stat(tmpFile)
	assert.NoError(t, err, "trace file should be created")
	assert.NotNil(t, traceLogger, "traceLogger should be initialized")
	assert.Equal(t, "c-123", clusterID, "clusterID should be cached")
}

func TestInitTraceFile_FeatureGateDisabled(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.SandboxTraceLogGate, false)
	resetTraceState(t)

	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "trace.log")
	t.Setenv(envTraceLogFile, tmpFile)
	t.Setenv(envClusterID, "c-disabled")

	InitTraceFile()

	assert.Nil(t, traceLogger, "traceLogger should remain nil when gate disabled")
	assert.Equal(t, "c-disabled", clusterID, "clusterID should still be cached")
	_, err := os.Stat(tmpFile)
	assert.True(t, os.IsNotExist(err), "trace file should NOT be created when gate disabled")
}

// --- WriteTraceToFile Tests ---

func TestWriteTraceToFile(t *testing.T) {
	tmpFile := setupTraceFile(t)

	writeTraceToFile([]byte(`{"traceId":"abc","spanId":"def"}`))

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)
	assert.Contains(t, string(content), `{"traceId":"abc","spanId":"def"}`)
	assert.True(t, content[len(content)-1] == '\n', "should end with newline (JSONL)")
}

func TestWriteTraceToFile_NilLogger(t *testing.T) {
	resetTraceState(t)
	// Should not panic when traceLogger is nil
	writeTraceToFile([]byte(`{"test":"data"}`))
}

func TestWriteTraceToFile_ConcurrentWrites(t *testing.T) {
	tmpFile := setupTraceFile(t)

	var wg sync.WaitGroup
	numWriters := 20
	wg.Add(numWriters)
	for i := 0; i < numWriters; i++ {
		go func(idx int) {
			defer wg.Done()
			writeTraceToFile([]byte(fmt.Sprintf(`{"writer":%d}`, idx)))
		}(i)
	}
	wg.Wait()

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	lines := strings.Count(string(content), "\n")
	assert.Equal(t, numWriters, lines, "should have exactly %d lines", numWriters)
}

// --- TruncatingWriter Tests ---

func TestTruncatingWriter_Truncation(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "truncate.log")

	rw := &truncatingWriter{
		path:    path,
		maxSize: 100, // 100 bytes max
	}
	assert.NoError(t, rw.openFile())

	// Write 80 bytes
	data := strings.Repeat("A", 80) + "\n"
	n, err := rw.Write([]byte(data))
	assert.NoError(t, err)
	assert.Equal(t, 81, n)
	assert.Equal(t, int64(81), rw.size)

	// Next write exceeds 100 bytes → should truncate first
	data2 := strings.Repeat("B", 30) + "\n"
	n, err = rw.Write([]byte(data2))
	assert.NoError(t, err)
	assert.Equal(t, 31, n)
	assert.Equal(t, int64(31), rw.size) // after truncation, only new data

	// Read file: should only contain the second write
	content, err := os.ReadFile(path)
	assert.NoError(t, err)
	assert.Equal(t, data2, string(content))
}

// --- TraceLog Integration Tests ---

func TestTraceLog_SuccessfulOperation(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			UID:               types.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
			CreationTimestamp: metav1.Time{Time: time.Date(2026, 1, 10, 8, 0, 0, 0, time.UTC)},
			Annotations:       map[string]string{"alibabacloud.com/instance-id": "i-test123"},
		},
	}

	traceLog(ctx, testModule, phaseAcsCreatePod, time.Now().Add(-100*time.Millisecond), true, "", pod)

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)
	assert.True(t, len(content) > 0)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))

	assert.Equal(t, "success", entry.Status)
	assert.Equal(t, "", entry.ErrorCode)
	assert.Equal(t, "ACS-Create-Pod", entry.Attributes.K8sLifecycleOperation)
	assert.Equal(t, "aaaaaaaabbbbccccddddeeeeeeeeeeee", entry.TraceID)
	assert.Equal(t, "HandleResource", entry.Name)
	assert.Equal(t, "INTERNAL", entry.Kind)
	assert.Equal(t, testModule, entry.Module)
	assert.Equal(t, "test-cluster", entry.Attributes.K8sClusterID)
	assert.Equal(t, "i-test123", entry.Attributes.K8sResourceID)
	assert.Equal(t, "2026-01-10T08:00:00Z", entry.PodCreationTime)
	assert.True(t, entry.CostTime >= 0)
	assert.Equal(t, 16, len(entry.SpanID))
}

func TestTraceLog_FailedOperation(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("11111111-2222-3333-4444-555555555555")},
	}

	traceLog(ctx, testModule, phaseAcsDeletePod, time.Now().Add(-50*time.Millisecond), false, "Conflict", pod)

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "error", entry.Status)
	assert.Equal(t, "Conflict", entry.ErrorCode)
	assert.Equal(t, "ACS-Delete-Pod", entry.Attributes.K8sLifecycleOperation)
}

func TestTraceLog_NilObject_SkipsOutput(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	traceLog(ctx, testModule, phaseAcsCreatePod, time.Now(), true, "", nil)

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)
	assert.Empty(t, content, "nil object should produce no trace output")
}

// --- TraceOperation Public API Tests ---

func TestTraceOperation_Success(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("op-uid-aaaa-bbbb-cccc-dddd")},
	}

	err := TraceOperation(ctx, testModule, phaseAcsCreatePod, pod, func() error {
		return nil
	})
	assert.NoError(t, err)

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "success", entry.Status)
	assert.Equal(t, "ACS-Create-Pod", entry.Attributes.K8sLifecycleOperation)
}

func TestTraceOperation_Error(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("op-uid-aaaa-bbbb-cccc-eeee")},
	}

	opErr := fmt.Errorf("network timeout")
	err := TraceOperation(ctx, testModule, phaseAcsPatch, pod, func() error {
		return opErr
	})
	assert.Equal(t, opErr, err, "should return original error")

	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "error", entry.Status)
	assert.Equal(t, "network timeout", entry.ErrorCode)
}

func TestTraceOperation_FeatureGateDisabled(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.SandboxTraceLogGate, false)
	resetTraceState(t)
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "trace.log")
	t.Setenv(envTraceLogFile, tmpFile)

	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("gate-off-uid")},
	}

	opErr := fmt.Errorf("something broke")
	err := TraceOperation(ctx, testModule, phaseAcsCreatePod, pod, func() error {
		return opErr
	})

	assert.Equal(t, opErr, err, "should still return original error even when gate is off")
	// No file should be created since feature gate is disabled
	_, statErr := os.Stat(tmpFile)
	assert.True(t, os.IsNotExist(statErr), "no trace file when gate disabled")
}

func TestTraceOperationTreatNotFoundAsSuccess_NotFoundError(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("delete-uid-aaaa-bbbb-cccc")},
	}

	notFoundErr := errors.NewNotFound(schema.GroupResource{Resource: "pods"}, "test-pod")
	err := TraceOperationTreatNotFoundAsSuccess(ctx, testModule, phaseAcsDeletePod, pod, func() error {
		return notFoundErr
	})

	// Original NotFound error is still returned to caller
	assert.True(t, errors.IsNotFound(err), "should return original NotFound error")

	// But trace records it as success
	content, readErr := os.ReadFile(tmpFile)
	assert.NoError(t, readErr)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "success", entry.Status, "NotFound should be treated as success in trace")
	assert.Equal(t, "", entry.ErrorCode, "no error code for NotFound-as-success")
}

func TestTraceOperationTreatNotFoundAsSuccess_OtherError(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("delete-uid-xxxx-yyyy-zzzz")},
	}

	conflictErr := errors.NewConflict(schema.GroupResource{Resource: "pods"}, "p", fmt.Errorf("conflict"))
	err := TraceOperationTreatNotFoundAsSuccess(ctx, testModule, phaseAcsDeletePod, pod, func() error {
		return conflictErr
	})

	assert.Equal(t, conflictErr, err, "should return original error")

	content, readErr := os.ReadFile(tmpFile)
	assert.NoError(t, readErr)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "error", entry.Status, "non-NotFound error should be error")
	assert.Equal(t, "Conflict", entry.ErrorCode)
}

func TestTraceOperationTreatNotFoundAsSuccess_Success(t *testing.T) {
	tmpFile := setupTraceFile(t)
	ctx := context.Background()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("delete-uid-success-0000")},
	}

	err := TraceOperationTreatNotFoundAsSuccess(ctx, testModule, phaseAcsDeletePod, pod, func() error {
		return nil
	})

	assert.NoError(t, err)

	content, readErr := os.ReadFile(tmpFile)
	assert.NoError(t, readErr)

	var entry traceLogEntry
	assert.NoError(t, json.Unmarshal(content[:len(content)-1], &entry))
	assert.Equal(t, "success", entry.Status)
}

// --- Visual End-to-End Test ---

// TestTraceOutput_Visual simulates a realistic sandbox lifecycle.
// Run with: go test ./pkg/utils/tracing/ -run TestTraceOutput_Visual -v
func TestTraceOutput_Visual(t *testing.T) {
	tmpFile := setupTraceFile(t)
	// Override clusterID for visual test
	clusterID = "c-2ze8f4g6h7j9k0l1m2n3"

	ctx := context.Background()
	podCreationTime := time.Now().Add(-8 * time.Second)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "my-agent-sandbox-7b8d9f",
			Namespace:         "sandbox-system",
			UID:               types.UID("f47ac10b-58cc-4372-a567-0e02b2c3d479"),
			CreationTimestamp: metav1.Time{Time: podCreationTime},
			Annotations: map[string]string{
				"alibabacloud.com/instance-id": "acs-j6c8e9f0g1h2i3j4k5l6",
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
				Annotations: map[string]string{utils.PodAnnotationAcsInstanceId: "acs-j6c8e9f0g1h2i3j4k5l6"},
			},
		},
	}

	scenarios := []struct {
		phase string
		delay time.Duration
		obj   interface{}
	}{
		{phaseAcsCreatePod, 15 * time.Millisecond, pod},
		{phaseAcsPausePod, 5 * time.Millisecond, pod},
		{phaseAcsPatch, 5 * time.Millisecond, pod},
		{phaseAcsDeletePod, 8 * time.Millisecond, pod},
		{phaseAcsCreatePod, 18 * time.Millisecond, pod},
		{phaseAcsResumePod, 20 * time.Millisecond, pod},
		{phaseAcsAgentRuntimeInit, 10 * time.Millisecond, sandbox},
		{phaseAcsPatch, 3 * time.Millisecond, sandbox},
		{phaseAcsDeletePod, 2 * time.Millisecond, pod},
	}

	for _, s := range scenarios {
		startTime := time.Now()
		time.Sleep(s.delay)
		traceLog(ctx, testModule, s.phase, startTime, true, "", s.obj)
	}

	// Read and display
	content, err := os.ReadFile(tmpFile)
	assert.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	t.Logf("\n=== Sandbox Lifecycle Trace Log (%d entries) ===", len(lines))
	t.Logf("%-4s %-26s %8s  %s", "#", "OPERATION", "COST(ms)", "STATUS")
	t.Logf("%s", strings.Repeat("-", 60))

	for i, line := range lines {
		var entry traceLogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		t.Logf("%-4d %-26s %8d  %s", i+1, entry.Attributes.K8sLifecycleOperation, entry.CostTime, entry.Status)
	}

	// Validate first entry in detail
	var first traceLogEntry
	assert.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	assert.Equal(t, "c-2ze8f4g6h7j9k0l1m2n3", first.Attributes.K8sClusterID)
	assert.Equal(t, "acs-j6c8e9f0g1h2i3j4k5l6", first.Attributes.K8sResourceID)
}
