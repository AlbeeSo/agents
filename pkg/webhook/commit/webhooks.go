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
