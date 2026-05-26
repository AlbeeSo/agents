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
//	err := tracing.TraceOperation(ctx, AcsCreatePod, pod, func() error {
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
// 由于项目有私有仓库依赖，go get gopkg.in/natefinch/lumberjack.v2 无法正常拉取。

// Phase represents a trace operation phase identifier.
// Each phase corresponds to a specific lifecycle operation in the controller.
type Phase string

// Qoder给出的替代方案是自实现一个零依赖的轻量 rotatingWriter来轮转日志文件：
const (
	// defaultTraceLogFile is the default path for the trace log file.
	// Override via environment variable SANDBOX_TRACE_LOG_FILE.
	defaultTraceLogFile = "/var/log/tracing/trace.log"

	// defaultModuleName is the default value written to the entry.module field.
	// Callers can override at startup via SetModuleName.
	defaultModuleName = "sandbox-controller"

	// defaultMaxSizeMB is the default max file size (in MB) before rotation.
	// Override via environment variable SANDBOX_TRACE_MAX_SIZE_MB.
	defaultMaxSizeMB = 100

	// defaultMaxBackups is the default number of rotated backup files to keep.
	// Override via environment variable SANDBOX_TRACE_MAX_BACKUPS.
	defaultMaxBackups = 3
)

var (
	traceFileOnce sync.Once
	// traceLogger 使用标准库 log.Logger，其 Output 方法内部已通过 mutex 保证并发安全，
	// 由标准库统一处理高并发下的串行写入，避免自实现锁带来的性能与正确性风险。
	traceLogger *log.Logger

	// moduleName is written to the "module" field of each emitted trace entry.
	// It can be overridden once at process startup via SetModuleName.
	moduleName = defaultModuleName
)

// SetModuleName overrides the module name written to trace entries.
// Intended to be called once at process startup before any trace activity.
// If never called, the module field defaults to "sandbox-controller".
func SetModuleName(name string) {
	if name == "" {
		return
	}
	moduleName = name
}

// 包初始化时主动调用一次 initTraceFile，避免每次写日志都判断/触发懒加载。
// 仅在 SandboxTraceLogGate 开启时才初始化 trace 日志文件；未开启时 traceLogger 保持 nil，
// writeTraceToFile 会直接返回，避免在非 ACS 环境下创建 /var/log/tracing/ 失败。
func init() {
	if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxTraceLogGate) {
		return
	}
	initTraceFile()
}

// getTraceFilePath returns the trace log file path from env or default.
func getTraceFilePath() string {
	if p := os.Getenv("SANDBOX_TRACE_LOG_FILE"); p != "" {
		return p
	}
	return defaultTraceLogFile
}

// initTraceFile initializes the trace log file (creates directory if needed)
// and constructs a goroutine-safe *log.Logger for subsequent writes.
// Called once via sync.Once at package init; tests may reset traceFileOnce/
// traceLogger and invoke this function explicitly.
func initTraceFile() {
	traceFileOnce.Do(func() {
		path := getTraceFilePath()
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "[tracing] failed to create trace log dir %s: %v\n", dir, err)
			return
		}
		rw := &rotatingWriter{
			path:       path,
			maxSize:    getEnvInt("SANDBOX_TRACE_MAX_SIZE_MB", defaultMaxSizeMB) * 1024 * 1024,
			maxBackups: int(getEnvInt("SANDBOX_TRACE_MAX_BACKUPS", defaultMaxBackups)),
		}
		if err := rw.openFile(); err != nil {
			fmt.Fprintf(os.Stderr, "[tracing] failed to open trace log file %s: %v\n", path, err)
			return
		}
		// log.New + Output 是标准库内置的并发安全文件写入实现，
		// 单条 Output 调用对底层 io.Writer 的写入受互斥锁保护，可直接用于高并发场景。
		// rotatingWriter.Write 在 log.Logger 的互斥锁保护下被调用，因此自身无需额外加锁。
		traceLogger = log.New(rw, "", 0)
	})
}

// --- rotatingWriter: 自实现的轻量日志轮转 io.Writer ---

// rotatingWriter implements io.Writer with size-based file rotation.
// It is designed to be used as the underlying writer of a *log.Logger,
// whose internal mutex guarantees that Write is never called concurrently.
type rotatingWriter struct {
	path       string
	maxSize    int64 // max file size in bytes
	maxBackups int   // number of old files to keep
	file       *os.File
	size       int64
}

func (w *rotatingWriter) openFile() error {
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
func (w *rotatingWriter) Write(p []byte) (n int, err error) {
	if w.size+int64(len(p)) > w.maxSize {
		if err := w.rotate(); err != nil {
			// rotation failed; continue writing to current file to avoid data loss
			fmt.Fprintf(os.Stderr, "[tracing] rotate failed: %v\n", err)
		}
	}
	n, err = w.file.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *rotatingWriter) rotate() error {
	if w.file != nil {
		w.file.Close()
	}

	// Remove the oldest backup if it exceeds maxBackups
	oldest := fmt.Sprintf("%s.%d", w.path, w.maxBackups)
	_ = os.Remove(oldest)

	// Shift existing backups: .2 -> .3, .1 -> .2, ...
	for i := w.maxBackups - 1; i >= 1; i-- {
		src := fmt.Sprintf("%s.%d", w.path, i)
		dst := fmt.Sprintf("%s.%d", w.path, i+1)
		_ = os.Rename(src, dst)
	}

	// Rename current file to .1
	_ = os.Rename(w.path, fmt.Sprintf("%s.1", w.path))

	// Open a fresh file
	return w.openFile()
}

// getEnvInt reads an integer from the named environment variable,
// returning defaultVal if unset or unparseable.
func getEnvInt(key string, defaultVal int) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return int64(defaultVal)
}

// Ensure rotatingWriter implements io.Writer at compile time.
var _ io.Writer = (*rotatingWriter)(nil)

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

// classifyError classifies Kubernetes API errors into structured error codes.
// Exposed so callers building their own spans can reuse the same classification.
func ClassifyError(err error) string {
	return classifyError(err)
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
	return err.Error()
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

// traceLog 构造并输出符合 OTel 风格的日志
func traceLog(ctx context.Context, phase Phase, startTime time.Time, success bool, errCode string, obj interface{}) {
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

	// 4. 构建日志结构体（Phase 已经是明确的语义标识，直接作为 lifecycle operation）
	entry := traceLogEntry{
		TraceID: traceID,
		SpanID:  spanID,
		Name:    "HandleResource", // 固定名称，也可根据需求动态化
		Kind:    "INTERNAL",
		Attributes: traceAttributes{
			K8sResourceUUID:       podUID,
			K8sClusterID:          os.Getenv("CLUSTER_ID"),
			K8sResourceID:         instanceID, // ACS 实例ID
			K8sLifecycleOperation: string(phase),
		},
		StartTime: startTime.UTC().Format(time.RFC3339),
		EndTime:   now.Format(time.RFC3339),
		Status:    "success",
	}

	entry.CostTime = now.Sub(startTime).Milliseconds()
	entry.Module = moduleName

	if !podCreationTime.IsZero() {
		entry.PodCreationTime = podCreationTime.UTC().Format(time.RFC3339)
	}

	if !success {
		entry.Status = "error"
		entry.ErrorCode = errCode
	}

	// 5. 序列化并输出
	logger := logf.FromContext(ctx).WithValues("method", "TraceLog")
	j, _ := json.Marshal(entry)

	// 使用统一标记，方便日志系统采集和过滤
	logger.WithValues("traceInfo", string(j)).Info("___acs_trace_log___")

	// 同时写入固定文件，便于本地读取做耗时分析
	writeTraceToFile(j)
}

// --- 公开接口 ---

// TraceOperation runs op() and emits a structured trace entry derived from
// phase and obj. The returned error is the original error from op().
//
// Usage:
//
//	err := tracing.TraceOperation(ctx, AcsCreatePod, pod, func() error {
//	    return r.Create(ctx, pod)
//	})
func TraceOperation(ctx context.Context, phase Phase, obj interface{}, op func() error) error {
	startTime := time.Now()
	err := op()
	if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxTraceLogGate) {
		return err
	}

	success := err == nil
	errCode := classifyError(err)

	traceLog(ctx, phase, startTime, success, errCode, obj)
	return err
}

// TraceOperationIgnoreNotFound is like TraceOperation but treats NotFound as success.
// Use this for Delete operations where NotFound is an acceptable outcome.
func TraceOperationIgnoreNotFound(ctx context.Context, phase Phase, obj interface{}, op func() error) error {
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

	traceLog(ctx, phase, startTime, success, errCode, obj)
	return err
}
