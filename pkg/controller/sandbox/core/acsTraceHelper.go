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

package core

import (
	"context"

	"github.com/openkruise/agents/pkg/utils/tracing"
)

// 本文件是 acsControl 对公共 tracing 包的薄包装。
// 核心逻辑（trace 文件输出、错误分类、Pod/Sandbox 信息提取等）已抽象到
// github.com/openkruise/agents/pkg/utils/tracing 包，供各 controller 复用。

// TraceOperation 通用的操作追踪装饰器，委托给 tracing 包。
// 用法: r.TraceOperation(ctx, AcsCreatePod, pod, func() error { return r.Create(ctx, pod) })
func (r *acsControl) TraceOperation(ctx context.Context, phase tracing.Phase, obj interface{}, operation func() error) error {
	return tracing.TraceOperation(ctx, phase, obj, operation)
}

// TraceOperationTreatNotFoundAsSuccess 包装一个操作并记录 trace，将 NotFound 在 trace 中视为成功。
// 原始 error（包括 NotFound）仍会返回给调用方自行处理。
// 用于 Delete 操作场景下，资源已不存在是可接受的结果。
func (r *acsControl) TraceOperationTreatNotFoundAsSuccess(ctx context.Context, phase tracing.Phase, obj interface{}, operation func() error) error {
	return tracing.TraceOperationTreatNotFoundAsSuccess(ctx, phase, obj, operation)
}
