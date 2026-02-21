package sandboxcr

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/sandbox/core"
	"github.com/openkruise/agents/pkg/sandbox-manager/clients"
	"github.com/openkruise/agents/pkg/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/pointer"
)

const (
	EnvKeyCreatePodInsteadOfSandbox = "CREATE_POD_INSTEAD_OF_SANDBOX"
)

func init() {
	FilteredAnnotationsOnCreation = append(FilteredAnnotationsOnCreation, "ops.alibabacloud.com/update-with-image-cache")
	if os.Getenv(EnvKeyCreatePodInsteadOfSandbox) == "true" {
		DefaultCreateSandbox = createPodInsteadOfSandbox
	}
}

var (
	sandboxControllerKind                = v1alpha1.GroupVersion.WithKind("Sandbox")
	PodAnnotationEnableAutoCreateSandbox = "alibabacloud.com/enable-auto-create-sandbox"
	PodAnnotationPauseTime               = "alibabacloud.com/pause-timestamp"
	PodAnnotationShutdownTime            = "alibabacloud.com/shutdown-timestamp"
)

// createPodInsteadOfSandbox is copied from acsControl of Sandbox Controller
func createPodInsteadOfSandbox(ctx context.Context, box *v1alpha1.Sandbox, client *clients.ClientSet) (*v1alpha1.Sandbox, error) {
	logger := klog.FromContext(ctx)
	logger.Info("will create pod instead of sandbox")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    box.Namespace,
			Name:         box.Name,
			GenerateName: box.GenerateName,
			Labels:       box.Spec.Template.Labels,
			Annotations:  box.Spec.Template.Annotations,
		},
		Spec: box.Spec.Template.Spec,
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	for k, v := range box.Annotations {
		pod.Annotations[k] = v
	}
	// 如果用户不配置，默认为false
	if pod.Spec.AutomountServiceAccountToken == nil {
		pod.Spec.AutomountServiceAccountToken = pointer.Bool(false)
	}
	pod.Annotations[utils.PodAnnotationCreatedBy] = utils.CreatedBySandbox
	pod.Annotations[utils.PodAnnotationEnablePaused] = utils.True
	pod.Annotations[PodAnnotationEnableAutoCreateSandbox] = utils.True
	if len(box.Spec.PersistentContents) > 0 {
		contents := strings.Join(box.Spec.PersistentContents, ",")
		pod.Annotations[utils.PodAnnotationSandboxPersistentContent] = contents
	}
	timeoutOpts := getTimeoutFromSandbox(box)
	if !timeoutOpts.PauseTime.IsZero() {
		pod.Annotations[PodAnnotationPauseTime] = strconv.FormatInt(timeoutOpts.PauseTime.UnixNano(), 10)
	}
	if !timeoutOpts.ShutdownTime.IsZero() {
		pod.Annotations[PodAnnotationShutdownTime] = strconv.FormatInt(timeoutOpts.ShutdownTime.UnixNano(), 10)
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	for k, v := range box.Labels {
		pod.Labels[k] = v
	}
	hash, _ := core.HashSandbox(box)
	pod.Labels[v1alpha1.PodLabelTemplateHash] = hash
	created, err := client.K8sClient.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		logger.Error(err, "create pod failed")
		return nil, err
	}
	logger.Info("create pod success", "pod", klog.KObj(created))
	box.Name = created.Name
	return box, nil
}
