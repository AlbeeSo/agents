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

package job

import (
	"context"
)

func DoCommit(ctx context.Context) (exitCode int) {
	var (
		containerID   = Config().ContainerID()
		containerName = Config().ContainerName()
		image         = Config().CommitImage()
		mod           = Config().JobMode()
	)
	if mod == JobInnerMode {
		return doInnerCommit(ctx, containerID, containerName, image)
	}
	return -1
}
