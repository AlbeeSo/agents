package commit

import (
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/openkruise/agents/api/v1alpha1"
)

type CommitPredicate struct {
	predicate.Funcs
}

func (p CommitPredicate) Create(e event.CreateEvent) bool {
	if e.Object == nil {
		klog.InfoS("CommitPredicate received create event with no object")
		return false
	}
	c, ok := e.Object.(*v1alpha1.Commit)
	if !ok {
		klog.InfoS("CommitPredicate Create convert object to  failed", "object", e.Object)
		return false
	}
	klog.V(4).InfoS("CommitPredicate  Create", "commit", c.Name, "namespace", c.Namespace, "uid", c.UID)
	return true
}

func (p CommitPredicate) Delete(e event.DeleteEvent) bool {
	return false
}

func (p CommitPredicate) Update(e event.UpdateEvent) bool {
	if e.ObjectOld == nil {
		klog.InfoS("CommitPredicate Update received update event with no old object")
		return false
	}
	if e.ObjectNew == nil {
		klog.InfoS("CommitPredicate Update received update event with no new object")
		return false
	}
	oldCommit := e.ObjectOld.(*v1alpha1.Commit)
	newCommit := e.ObjectNew.(*v1alpha1.Commit)

	if newCommit.DeletionTimestamp != nil && oldCommit.DeletionTimestamp == nil {
		klog.V(4).InfoS("CommitPredicate Update Need Update for delete", "commit", newCommit.Name, "namespace", newCommit.Namespace, "uid", newCommit.UID)
		return true
	}
	if oldCommit.Generation != newCommit.Generation {
		return true
	}
	// Skip if ResourceVersion is the same
	if oldCommit.ResourceVersion == newCommit.ResourceVersion {
		return false
	}
	if !oldCommit.DeletionTimestamp.IsZero() && !newCommit.DeletionTimestamp.IsZero() {
		return false
	}
	// 忽略所有其他更新
	return false
}
