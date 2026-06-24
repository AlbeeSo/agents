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

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/klog/v2"

	jobutil "github.com/openkruise/agents/pkg/controller/commit/job"
)

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "-v" || os.Args[1] == "--version") {
		os.Exit(0)
	}
	ctx, cancel := context.WithCancel(context.Background())
	signCh := make(chan os.Signal, 1)
	signal.Notify(signCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		klog.InfoS("received signal,exiting", "signal", <-signCh)
		cancel()
	}()
	var exitCode int
	action := os.Getenv(jobutil.EnvAgentJobActionKey)
	switch action {
	case jobutil.EnvAgentJobActionCommit:
		exitCode = jobutil.DoCommit(ctx)
	default:
		// todo  more
	}
	klog.InfoS("job complete", "action", action, "exitCode", exitCode)
	os.Exit(exitCode)
	return
}
