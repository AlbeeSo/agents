package provider

import (
	"fmt"
	"regexp"
	"strconv"
	"time"

	"gitlab.alibaba-inc.com/serverlessinfra/acs-sdk-go/v2/client"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	commitutil "github.com/openkruise/agents/pkg/utils/commit"
)

type CommitStats struct {
	CommitId          string `json:"commit_id"`
	InstanceId        string `json:"instance_id"`
	TotalDuration     int64  `json:"total_duration_ms"`
	PullImageDuration int64  `json:"pull_image_duration_ms"`
	PullImageSize     int64  `json:"pull_image_size_bytes"`
	PullImageUsage    int64  `json:"pull_image_usage_bytes"`
	CommitDuration    int64  `json:"commit_duration_ms"`
	PushImageDuration int64  `json:"push_image_duration_ms"`
	CommitImageSize   int64  `json:"commit_image_size_bytes"`
	CommitImageUsage  int64  `json:"commit_image_usage_bytes"`
	Status            string `json:"status"`
	FailedStage       string `json:"failed_stage,omitempty"`
}

type StageTime struct {
	Start time.Time
	End   time.Time
}

func (s *CommitStats) Messages() string {
	return fmt.Sprintf("commit_id=%s,instance_id=%s,total_duration_ms=%d,pull_image_duration_ms=%d,commit_duration_ms=%d,push_image_duration_ms=%d,pull_image_size_bytes=%d,pull_image_usage_bytes=%d,commit_image_size_bytes=%d,commit_image_usage_bytes=%d,status=%s,failedStage=%s",
		s.CommitId,
		s.InstanceId,
		s.TotalDuration,
		s.PullImageDuration,
		s.CommitDuration,
		s.PushImageDuration,
		s.PullImageSize,
		s.PullImageUsage,
		s.CommitImageSize,
		s.CommitImageUsage,
		s.Status,
		s.FailedStage,
	)
}

func parseConditions(remoteCommit *client.DescribeCommitsResponseBodyCommits, commit *agentsv1alpha1.Commit) *CommitStats {
	stats := &CommitStats{
		CommitId:   commit.Status.CommitID,
		InstanceId: commit.Annotations[utils.PodAnnotationAcsInstanceId],
		Status:     "Unknown", // 默认未知状态
	}
	stats.Status = *remoteCommit.Phase
	stages := map[string]*StageTime{
		string(agentsv1alpha1.CommitConditionTypePullBaseImage):      {},
		string(agentsv1alpha1.CommitConditionTypeCommitContainer):    {},
		string(agentsv1alpha1.CommitConditionTypePushCommittedImage): {},
	}

	var firstTime, lastTime time.Time
	for _, cond := range remoteCommit.Conditions {
		t := commitutil.StringToMetaV1Time(*cond.RecordTime).Time
		if firstTime.IsZero() || t.Before(firstTime) {
			firstTime = t
		}
		if lastTime.IsZero() || t.After(lastTime) {
			lastTime = t
		}

		stage := stages[*cond.Type]
		if stage == nil {
			continue
		}
		switch *cond.Status {
		case "Running":
			stage.Start = t

		case "Success":
			stage.End = t
			if *cond.Type == string(agentsv1alpha1.CommitConditionTypeCommitContainer) && cond.Message != nil {
				stats.CommitImageSize, stats.CommitImageUsage = extractImageMetrics(*cond.Message)
			}
			if *cond.Type == string(agentsv1alpha1.CommitConditionTypePullBaseImage) && cond.Message != nil {
				stats.PullImageSize, stats.PullImageUsage = extractImageMetrics(*cond.Message)
			}
		case "Failed":
			stage.End = t
			stats.FailedStage = *cond.Type

		}
	}

	if pullStage := stages["PullBaseImage"]; !pullStage.Start.IsZero() && !pullStage.End.IsZero() {
		stats.PullImageDuration = pullStage.End.Sub(pullStage.Start).Milliseconds()
	}
	if commitStage := stages["CommitContainer"]; !commitStage.Start.IsZero() && !commitStage.End.IsZero() {
		stats.CommitDuration = commitStage.End.Sub(commitStage.Start).Milliseconds()
	}
	if pushStage := stages["PushCommittedImage"]; !pushStage.Start.IsZero() && !pushStage.End.IsZero() {
		stats.PushImageDuration = pushStage.End.Sub(pushStage.Start).Milliseconds()
	}
	if !firstTime.IsZero() && !lastTime.IsZero() {
		stats.TotalDuration = lastTime.Sub(firstTime).Milliseconds()
	}

	return stats
}

func extractImageMetrics(msg string) (size int64, usage int64) {
	// commit image size: 123456789, commit image usage: 123456789
	re := regexp.MustCompile(`image size:\s*(\d+).*?image usage:\s*(\d+)`)
	matches := re.FindStringSubmatch(msg)
	if len(matches) == 3 {
		if s, err := strconv.ParseInt(matches[1], 10, 64); err == nil {
			size = s
		}
		if u, err := strconv.ParseInt(matches[2], 10, 64); err == nil {
			usage = u
		}
	}
	return
}
