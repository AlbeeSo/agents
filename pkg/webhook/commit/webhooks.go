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

package commit

import (
	"flag"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/openkruise/agents/pkg/webhook/commit/mutating"
	"github.com/openkruise/agents/pkg/webhook/commit/validating"
	"github.com/openkruise/agents/pkg/webhook/types"
)

var (
	defaultCommitTTL    = 7 * 24 * time.Hour
	defaultMaxCommitTTL = 30 * 24 * time.Hour
)

func init() {
	flag.DurationVar(&defaultCommitTTL, "default-commit-ttl", defaultCommitTTL, "Default ttl for commit.")
	flag.DurationVar(&defaultMaxCommitTTL, "max-commit-ttl", defaultMaxCommitTTL, "Max ttl for commit.")
}
func GetHandlerGetters() []types.HandlerGetter {
	return []types.HandlerGetter{
		func(mgr manager.Manager) types.Handler {
			return &mutating.CommitDefaulter{
				Client:     mgr.GetClient(),
				Decoder:    admission.NewDecoder(mgr.GetScheme()),
				DefaultTTL: defaultCommitTTL,
			}
		},
		func(mgr manager.Manager) types.Handler {
			return &validating.CommitValidatingHandler{
				Client:  mgr.GetClient(),
				Decoder: admission.NewDecoder(mgr.GetScheme()),
				MaxTtl:  defaultMaxCommitTTL,
			}
		},
	}
}
