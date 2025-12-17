package webhook

import (
	"github.com/openkruise/agents/pkg/webhook/checkpoint"
	"github.com/openkruise/agents/pkg/webhook/commit"
	"github.com/openkruise/agents/pkg/webhook/pods"
)

func init() {
	HandlerGetters = append(HandlerGetters, pods.GetHandlerGetters()...)
	HandlerGetters = append(HandlerGetters, commit.GetHandlerGetters()...)
	HandlerGetters = append(HandlerGetters, checkpoint.GetHandlerGetters()...)
}
