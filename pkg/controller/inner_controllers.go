package controller

import (
	bypass_sandbox "github.com/openkruise/agents/pkg/controller/bypass-sandbox"
	"github.com/openkruise/agents/pkg/controller/checkpoint"
	"github.com/openkruise/agents/pkg/controller/commit"
)

func init() {
	controllerAddFuncs = append(controllerAddFuncs, commit.Add)
	controllerAddFuncs = append(controllerAddFuncs, checkpoint.Add)
	controllerAddFuncs = append(controllerAddFuncs, bypass_sandbox.Add)
}
