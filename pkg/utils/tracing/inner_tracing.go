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

// Package tracing provides reusable OpenTelemetry-style trace logging helpers
// for sandbox controllers. It is intentionally independent of any specific
// controller so that multiple controllers can share the same instrumentation.
//
// Typical usage:
//
//	err := tracing.TraceOperation(ctx, "sandbox-controller", AcsCreatePod, pod, func() error {
//	    return r.Create(ctx, pod)
//	})
//
// Trace records are emitted through the controller-runtime logger and also
// appended to a JSONL file (path overridable via SANDBOX_TRACE_LOG_FILE).
// The file output is gated by the SandboxTraceLog feature gate so that
// non-ACS environments are not affected.
package tracing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	corev1 "k8s.io/api/core/v1"

	"k8s.io/apimachinery/pkg/api/errors"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// --- Trace file output configuration ---

const (
	// envTraceLogFile overrides the default trace log file path.
	envTraceLogFile = "SANDBOX_TRACE_LOG_FILE"
	// envTraceMaxSizeMB overrides the default max trace log file size (in MB).
	envTraceMaxSizeMB = "SANDBOX_TRACE_MAX_SIZE_MB"
	// envClusterID provides the K8s cluster id written to trace entries.
	envClusterID = "CLUSTER_ID"

	// defaultTraceLogFile is the default path for the trace log file.
	// Override via environment variable SANDBOX_TRACE_LOG_FILE.
	defaultTraceLogFile = "/var/log/tracing/trace.log"

	// defaultMaxSizeMB is the default max file size (in MB) before truncation.
	// Override via environment variable SANDBOX_TRACE_MAX_SIZE_MB.
	defaultMaxSizeMB = 500

	// maxErrorCodeLen is the maximum number of characters kept in the errorCode field
	// to avoid leaking sensitive information (IP, token) or bloating JSON logs.
	maxErrorCodeLen = 256
)

var (
	traceFileOnce sync.Once
	// traceLogger 使用标准库 log.Logger，其 Output 方法内部已通过 mutex 保证并发安全，
	// 由标准库统一处理高并发下的串行写入，避免自实现锁带来的性能与正确性风险。
	traceLogger *log.Logger

	// clusterID 在 init 时缓存，避免热路径中每次调用 os.Getenv。
	clusterID string
)

// getTraceFilePath returns the trace log file path from env or default.
func getTraceFilePath() string {
	if p := os.Getenv(envTraceLogFile); p != "" {
		return p
	}
	return defaultTraceLogFile
}

// InitTraceFile 初始化 trace 日志文件（必要时创建目录），并构造并发安全的 *log.Logger 供后续写入使用。
// 仅当 SandboxTraceLogGate 开启时才打开 trace 文件；关闭时 traceLogger 保持 nil，
// writeTraceToFile 直接返回，避免在非 ACS 环境下创建 /var/log/tracing/ 失败。
// 由调用方（如 NewAcsControl）在启动时显式调用；sync.Once 保证重复调用安全。
func InitTraceFile() {
	traceFileOnce.Do(func() {
		clusterID = os.Getenv(envClusterID)
		if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxTraceLogGate) {
			return
		}
		path := getTraceFilePath()
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "[tracing] failed to create trace log dir %s: %v\n", dir, err)
			return
		}
		rw := &truncatingWriter{
			path:    path,
			maxSize: getEnvInt64(envTraceMaxSizeMB, defaultMaxSizeMB) * 1024 * 1024,
		}
		if err := rw.openFile(); err != nil {
			fmt.Fprintf(os.Stderr, "[tracing] failed to open trace log file %s: %v\n", path, err)
			return
		}
		traceLogger = log.New(rw, "", 0)
	})
}

// truncatingWriter implements io.Writer with size-based truncation.
// When the file exceeds maxSize, it is truncated and writing restarts from the beginning.
// It is designed to be used as the underlying writer of a *log.Logger,
// whose internal mutex guarantees that Write is never called concurrently.
type truncatingWriter struct {
	path    string
	maxSize int64 // max file size in bytes
	file    *os.File
	size    int64
}

func (w *truncatingWriter) openFile() error {
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	w.file = f
	w.size = info.Size()
	return nil
}

// Write implements io.Writer. Called under log.Logger's mutex, so no extra lock needed.
func (w *truncatingWriter) Write(p []byte) (n int, err error) {
	if w.size+int64(len(p)) > w.maxSize {
		if err := w.truncate(); err != nil {
			fmt.Fprintf(os.Stderr, "[tracing] truncate failed: %v\n", err)
		}
	}
	n, err = w.file.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *truncatingWriter) truncate() error {
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}
	w.size = 0
	return nil
}

var _ io.Writer = (*truncatingWriter)(nil)

// getEnvInt64 reads an integer from the named environment variable,
// returning defaultVal if unset or unparseable.
func getEnvInt64(key string, defaultVal int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return defaultVal
}

// writeTraceToFile appends a JSON line to the trace log file.
// 借助 log.Logger 提供的内置并发安全写入，无需显式加锁。
func writeTraceToFile(jsonData []byte) {
	if traceLogger == nil {
		return
	}
	// log.Logger.Output 会在末尾自动补 \n，输出 JSONL 格式。
	_ = traceLogger.Output(0, string(jsonData))
}

// --- 内部结构体定义，用于构建目标 JSON ---

// traceAttributes 对应 JSON 中的 attributes 字段
type traceAttributes struct {
	K8sResourceUUID       string `json:"k8s.resource.uuid,omitempty"`
	K8sClusterID          string `json:"k8s.cluster.id,omitempty"`
	K8sResourceID         string `json:"k8s.resource.id,omitempty"`         // ACS Instance ID, Disk ID, etc.
	K8sLifecycleOperation string `json:"k8s.lifecycle.operation,omitempty"` // create, update, delete, pause, resume
}

// traceLogEntry 对应最终输出的 JSON 结构
type traceLogEntry struct {
	TraceID         string          `json:"traceId"`
	SpanID          string          `json:"spanId"`
	Name            string          `json:"name"`
	Kind            string          `json:"kind"`
	Attributes      traceAttributes `json:"attributes"`
	StartTime       string          `json:"startTime"`
	EndTime         string          `json:"endTime"`
	Status          string          `json:"status"` // success, error
	ErrorCode       string          `json:"errorCode,omitempty"`
	Module          string          `json:"module"`
	CostTime        int64           `json:"costTime"`
	PodCreationTime string          `json:"podCreationTime,omitempty"`
}

// --- 辅助函数 ---

// generateSpanID 生成一个16字符的随机十六进制字符串作为 SpanID
func generateSpanID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func classifyError(err error) string {
	if err == nil {
		return ""
	}
	if errors.IsNotFound(err) {
		return "NotFound"
	}
	if errors.IsConflict(err) {
		return "Conflict"
	}
	if errors.IsTimeout(err) || errors.IsServerTimeout(err) {
		return "Timeout"
	}
	if errors.IsAlreadyExists(err) {
		return "AlreadyExists"
	}
	s := err.Error()
	if len(s) > maxErrorCodeLen {
		s = s[:maxErrorCodeLen]
	}
	return s
}

// extractPodInfo extracts UID, InstanceID and CreationTime from a Pod or Sandbox object.
func extractPodInfo(obj interface{}) (podUID, instanceID string, podCreationTime time.Time) {
	if pod, ok := obj.(*corev1.Pod); ok && pod != nil {
		podUID = string(pod.UID)
		podCreationTime = pod.CreationTimestamp.Time

		if pod.Annotations != nil {
			// Extract InstanceID (alibabacloud standard takes priority over ECI)
			if id, ok := pod.Annotations["alibabacloud.com/instance-id"]; ok {
				instanceID = id
			} else if id, ok := pod.Annotations["k8s.aliyun.com/eci-instance-id"]; ok {
				instanceID = id
			}
		}
	} else if box, ok := obj.(*agentsv1alpha1.Sandbox); ok && box != nil {
		podUID = string(box.UID)
		podCreationTime = box.CreationTimestamp.Time
		if box.Status.PodInfo.Annotations != nil {
			instanceID = box.Status.PodInfo.Annotations[utils.PodAnnotationAcsInstanceId]
		}
	}
	return
}

// --- 核心埋点函数 ---

// traceLog 构造并输出符合 OTel 风格的日志。
// module 标识调用方（如 sandbox-controller、sandbox-manager），写入 entry.module 字段。
func traceLog(ctx context.Context, module, phase string, startTime time.Time, success bool, errCode string, obj interface{}) {
	now := time.Now().UTC()

	// 1. 提取对象信息
	podUID, instanceID, podCreationTime := extractPodInfo(obj)

	// 2. Derive TraceID from the resource UID (hyphens stripped) so all spans
	// within the same resource lifecycle share the same trace context.
	// Return early if UID is absent — the caller is responsible for passing
	// a valid, already-persisted resource object.
	if podUID == "" {
		return
	}
	traceID := strings.ReplaceAll(podUID, "-", "")

	// 3. 生成 SpanID
	spanID := generateSpanID()

	// 4. 构建日志结构体（phase 已经是明确的语义标识，直接作为 lifecycle operation）
	entry := traceLogEntry{
		TraceID: traceID,
		SpanID:  spanID,
		Name:    "HandleResource", // 固定名称，也可根据需求动态化
		Kind:    "INTERNAL",
		Attributes: traceAttributes{
			K8sResourceUUID:       podUID,
			K8sClusterID:          clusterID,
			K8sResourceID:         instanceID, // ACS 实例ID
			K8sLifecycleOperation: phase,
		},
		StartTime: startTime.UTC().Format(time.RFC3339),
		EndTime:   now.Format(time.RFC3339),
		Status:    "success",
	}

	entry.CostTime = now.Sub(startTime).Milliseconds()
	entry.Module = module

	if !podCreationTime.IsZero() {
		entry.PodCreationTime = podCreationTime.UTC().Format(time.RFC3339)
	}

	if !success {
		entry.Status = "error"
		entry.ErrorCode = errCode
	}

	// 5. 序列化并输出
	logger := logf.FromContext(ctx).WithValues("method", "TraceLog")
	j, err := json.Marshal(entry)
	if err != nil {
		logger.Error(err, "failed to marshal trace entry")
		return
	}

	// 使用统一标记，方便日志系统采集和过滤
	logger.WithValues("traceInfo", string(j)).Info("___acs_trace_log___")

	// 同时写入固定文件，便于本地读取做耗时分析
	writeTraceToFile(j)
}

// --- 公开接口 ---

// TraceOperation runs op() and emits a structured trace entry derived from
// phase and obj. The returned error is the original error from op().
// module 标识调用方组件（如 "sandbox-controller"、"sandbox-manager"），写入 entry.module 字段。
//
// Usage:
//
//	err := tracing.TraceOperation(ctx, "sandbox-controller", AcsCreatePod, pod, func() error {
//	    return r.Create(ctx, pod)
//	})
func TraceOperation(ctx context.Context, module, phase string, obj interface{}, op func() error) error {
	startTime := time.Now()
	err := op()
	if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxTraceLogGate) {
		return err
	}

	success := err == nil
	errCode := classifyError(err)

	traceLog(ctx, module, phase, startTime, success, errCode, obj)
	return err
}

// TraceOperationTreatNotFoundAsSuccess is like TraceOperation but treats NotFound as success in trace logging.
// The original error (including NotFound) is still returned to the caller for further handling.
// Use this for Delete operations where NotFound is an acceptable outcome.
// module 标识调用方组件（如 "sandbox-controller"、"sandbox-manager"），写入 entry.module 字段。
func TraceOperationTreatNotFoundAsSuccess(ctx context.Context, module, phase string, obj interface{}, op func() error) error {
	startTime := time.Now()
	err := op()
	if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxTraceLogGate) {
		return err
	}

	success := err == nil || errors.IsNotFound(err)
	errCode := ""
	if err != nil && !errors.IsNotFound(err) {
		errCode = classifyError(err)
	}

	traceLog(ctx, module, phase, startTime, success, errCode, obj)
	return err
}
