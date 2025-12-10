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

package commit

import (
	"fmt"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/distribution/reference"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	agentsapiv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
)

var (
	// for event
	EventCommitFailed = "Failed"

	ConditionStatusMapDeprecated = map[string]metav1.ConditionStatus{
		// start processing
		"Running": metav1.ConditionFalse,
		// processing succeeded
		"Success": metav1.ConditionTrue,
		// processing failed
		"Failed": metav1.ConditionFalse,
	}
)

func ParseImageReferences(image string) (string, string, error) {
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return "", "", err
	}

	tagged, ok := named.(reference.Tagged)
	if !ok {
		return "", "", fmt.Errorf("image must be tagged")
	}

	repo := reference.FamiliarName(named)
	domain := reference.Domain(named)
	path := reference.Path(named)
	repo = domain + "/" + path

	tag := tagged.Tag()
	return repo, tag, nil
}

// mergeConditions avoids duplicates
func MergeConditions(existing, new []metav1.Condition) []metav1.Condition {
	seen := make(map[string]bool)
	result := make([]metav1.Condition, 0, len(existing)+len(new))
	makeKey := func(c metav1.Condition) string {
		return fmt.Sprintf("%s-%s-%s-%s", c.Type, c.Status, c.Reason, c.Message)
	}
	for _, c := range existing {
		key := makeKey(c)
		if !seen[key] {
			seen[key] = true
			result = append(result, c)
		}
	}

	for _, c := range new {
		key := makeKey(c)
		if !seen[key] {
			seen[key] = true
			result = append(result, c)
		}
	}
	return result
}

func ConvertConditionType(conditionType string, status string) string {
	return fmt.Sprintf("%s%s", conditionType, status)
}
func ConvertConditionStatus(status string) metav1.ConditionStatus {
	_, ok := ConditionStatusMapDeprecated[status]
	if ok {
		return ConditionStatusMapDeprecated[status]
	}
	return metav1.ConditionStatus(status)
}

func StringToMetaV1Time(timeStr string) metav1.Time {
	t, err := time.Parse(time.RFC3339Nano, timeStr)
	if err != nil {
		t, err = time.Parse(time.RFC3339, timeStr)
		if err != nil {
			klog.ErrorS(err, "Failed to parse time", "time", timeStr)
			return metav1.Time{}
		}
	}
	return metav1.NewTime(t)
}
func GenerateClientToken(commit *agentsapiv1alpha1.Commit) string {
	return fmt.Sprintf("%s",
		string(commit.UID),
	)
}

func SetCommitCondition(existCondition *[]metav1.Condition, newCondition metav1.Condition) {
	currentCond := GetCommitCondition(existCondition, newCondition.Type)
	if currentCond != nil && currentCond.Status == newCondition.Status && currentCond.Reason == newCondition.Reason &&
		currentCond.Message == newCondition.Message && currentCond.LastTransitionTime == newCondition.LastTransitionTime {
		return
	} else if currentCond == nil {
		*existCondition = append(*existCondition, newCondition)
		return
	}
	currentCond.Status = newCondition.Status
	currentCond.LastTransitionTime = newCondition.LastTransitionTime
	currentCond.Reason = newCondition.Reason
	currentCond.Message = newCondition.Message
}

func GetCommitCondition(existConditions *[]metav1.Condition, condType string) *metav1.Condition {
	for i := range *existConditions {
		c := &(*existConditions)[i]
		if c.Type == condType {
			return c
		}
	}
	return nil
}

// 404 no need retry, just report failed
func ErrorNeedRetry(err error) (bool, error) {
	if err == nil {
		return false, nil
	}
	if realErr, ok := err.(*tea.SDKError); ok {
		// API error is too complex
		wrapError := fmt.Errorf("%s", *realErr.Message)
		errorNotFound := realErr.StatusCode != nil && *realErr.StatusCode == 404
		return !errorNotFound, wrapError
	}
	return true, err
}
