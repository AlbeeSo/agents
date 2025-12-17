package main

import (
	"github.com/openkruise/agents/pkg/utils/webhookutils"
	// import the package to trigger the init function and load the configuration file.
	_ "github.com/openkruise/agents/pkg/utils/configuration"
)

var (
	version = "unknown"
)

func init() {
	webhookutils.SetVersion(version)
}
