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

// Blank import wires enterprise-only side effects (e.g. SecurityTokenPropagator that
// writes the issued security token onto the sandbox runtime during claim) into the
// inner identity registry. The subpackage's init() is the single entry point for
// these registrations; importing it here is the documented way to opt the
// sandbox-manager binary into them without modifying community baseline files in
// pkg/identity.
import (
	// Blank import wires enterprise-only identity provider into the identity registry.
	_ "github.com/openkruise/agents/pkg/identity/inner"
	// Blank import wires enterprise-only CSI mount enrichers (NodePublishVolumeEnricher,
	// BuildStorageAuthAnnotation) that inject RRSA credential provider names into
	// VolumeAttributes and build the storage-auth annotation with OSS bucket metadata.
	_ "github.com/openkruise/agents/pkg/utils/csiutils/inner"
)
