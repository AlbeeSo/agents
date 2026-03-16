package sandboxcr

import "github.com/openkruise/agents/api/v1alpha1"

func init() {
	DefaultPostProcessClonedSandbox = postProcessACSClonedSandbox
}

const (
	AnnotationACSRestoreFrom = "checkpoint.alibabacloud.com/restore-from"
)

func postProcessACSClonedSandbox(sbx *v1alpha1.Sandbox) {
	if sbx.Spec.Template.Annotations == nil {
		sbx.Spec.Template.Annotations = make(map[string]string)
	}
	sbx.Spec.Template.Annotations[AnnotationACSRestoreFrom] = sbx.Annotations[v1alpha1.AnnotationRestoreFrom]
}
