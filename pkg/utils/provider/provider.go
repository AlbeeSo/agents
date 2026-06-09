package provider

import (
	"context"
	"fmt"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/openkruise/agents/pkg/utils/openapi"
	"gitlab.alibaba-inc.com/serverlessinfra/acs-sdk-go/v2/client"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	commitutil "github.com/openkruise/agents/pkg/utils/commit"
)

type ResponseBody struct {
	Code      int
	Reason    string
	Message   string
	RequestId string
}

const (
	CheckpointStatusPending   string = "Pending"
	CheckpointStatusCreating  string = "Creating"
	CheckpointStatusUnhealthy string = "Unhealthy"
	CheckpointStatusAvailable string = "Available"
	CheckpointStatusInUse     string = "InUse"
)

type Provider interface {
	// commit
	CreateCommit(ctx context.Context, commit *agentsv1alpha1.Commit) (string, error)
	DeleteCommit(ctx context.Context, commit *agentsv1alpha1.Commit) error
	DescribeCommit(ctx context.Context, commit *agentsv1alpha1.Commit) (*agentsv1alpha1.Commit, error)

	// checkpoint
	CreateCheckpoint(ctx context.Context, Checkpoint *agentsv1alpha1.Checkpoint, instanceId string) (string, *ResponseBody, error)
	DeleteCheckpoint(ctx context.Context, Checkpoint *agentsv1alpha1.Checkpoint) (*ResponseBody, error)
	DescribeCheckpoint(ctx context.Context, Checkpoint *agentsv1alpha1.Checkpoint) (*agentsv1alpha1.Checkpoint, *ResponseBody, error)
}

type ProviderFactory interface {
	NewProvider(ctx context.Context, commit *agentsv1alpha1.Commit) (Provider, error)
}

type PlmProvider struct {
	Client openapi.Client
	Region string
}

func NewProvider() (Provider, error) {
	client, err := openapi.CreateAcsClient()
	if err != nil {
		return nil, err
	}
	provider := NewPlmProvider(client)
	return provider, nil
}

func NewPlmProvider(client openapi.Client) Provider {
	region := utils.GetRegionFromEnv()
	return &PlmProvider{
		Client: client,
		Region: region,
	}
}

func (p *PlmProvider) CreateCommit(ctx context.Context, commit *agentsv1alpha1.Commit) (string, error) {
	// parse image
	image, tag, err := commitutil.ParseImageReferences(commit.Spec.Image)
	if err != nil {
		return "", err
	}
	req := client.CreateCommitRequest{
		ClientToken:   tea.String(commitutil.GenerateClientToken(commit)),
		InstanceId:    tea.String(commit.Annotations[utils.PodAnnotationAcsInstanceId]),
		ContainerName: tea.String(commit.Spec.ContainerName),
		Image: &client.CreateCommitRequestImage{
			Repository: tea.String(image),
			Tag:        tea.String(tag),
		},
		SquashLayer:    tea.Int32(commit.Spec.SquashLayer),
		TimeoutSeconds: tea.Int32(commit.Spec.TimeoutSeconds),
		RegionId:       tea.String(p.Region),
	}
	resp, err := p.Client.CreateCommit(&req)
	if err != nil {
		klog.ErrorS(err, "CreateCommit", "commit", klog.KObj(commit))
		return "", err
	}
	if resp == nil || resp.StatusCode == nil || resp.Body == nil {
		return "", fmt.Errorf("resp is nil")
	}
	if *resp.StatusCode != 200 {
		return "", fmt.Errorf("resp status code is not 200")
	}
	if resp.Body.Success == nil || !*resp.Body.Success {
		return "", fmt.Errorf("resp body success is false")
	}
	commitId := *resp.Body.CommitId
	klog.InfoS("Create commit", "commit", klog.KObj(commit), "requestID", resp.Body.RequestId)
	return commitId, nil
}

func (p *PlmProvider) DescribeCommit(ctx context.Context, commit *agentsv1alpha1.Commit) (*agentsv1alpha1.Commit, error) {
	req := client.DescribeCommitsRequest{
		RegionId: tea.String(p.Region),
	}
	req.CommitIds = tea.StringSlice([]string{commit.Status.CommitID})
	resp, err := p.Client.DescribeCommits(&req)
	if err != nil {
		klog.ErrorS(err, "DescribeCommit", "commit", klog.KObj(commit), "commitIDs", commit.Status.CommitID)
		return nil, err
	}
	if resp == nil || resp.StatusCode == nil || resp.Body == nil {
		return nil, fmt.Errorf("resp is nil")
	}
	if *resp.StatusCode != 200 {
		return nil, fmt.Errorf("resp status code is not 200")
	}
	if resp.Body.Success == nil || !*resp.Body.Success {
		return nil, fmt.Errorf("resp body success is false")
	}
	commitCopy := commit.DeepCopy()
	var remoteCommit *client.DescribeCommitsResponseBodyCommits
	for _, c := range resp.Body.Commits {
		if *c.CommitId == commit.Status.CommitID {
			remoteCommit = c
		}
	}
	if remoteCommit == nil {
		// complete phase
		commitCopy.Status.Phase = agentsv1alpha1.CommitPhaseFailed
		now := metav1.Now()
		commitCopy.Status.CompletionTime = &now
		commitCopy.Status.Conditions = commitutil.MergeConditions(commitCopy.Status.Conditions, []metav1.Condition{
			{
				LastTransitionTime: now,
				Message:            "Commit not found",
				Status:             metav1.ConditionFalse,
				Type:               string(agentsv1alpha1.CommitConditionTypeNotFound),
				Reason:             string(agentsv1alpha1.CommitConditionTypeNotFound),
			},
		})
		return commitCopy, nil
	}
	conditions := []metav1.Condition{}
	var completeTime *metav1.Time
	for index, cs := range remoteCommit.Conditions {
		recordTime := commitutil.StringToMetaV1Time(*cs.RecordTime)
		reason := commitutil.ConvertConditionType(*cs.Type, *cs.Status)
		complete := (*remoteCommit.Phase == string(agentsv1alpha1.CommitPhaseSucceeded)) || (*remoteCommit.Phase == string(agentsv1alpha1.CommitPhaseFailed))
		if complete && index == len(remoteCommit.Conditions)-1 {
			completeTime = &recordTime
		}
		newCondition := metav1.Condition{
			LastTransitionTime: recordTime,
			Message:            *cs.Message,
			Status:             commitutil.ConvertConditionStatus(*cs.Status),
			Type:               *cs.Type,
			Reason:             reason,
		}
		commitutil.SetCommitCondition(&conditions, newCondition)
	}
	if len(conditions) != 0 {
		commitCopy.Status.Conditions = conditions
	}
	if *remoteCommit.Phase != "" {
		commitCopy.Status.Phase = agentsv1alpha1.CommitPhase(*remoteCommit.Phase)
	}
	if completeTime != nil {
		commitCopy.Status.CompletionTime = completeTime
	}
	if commitCopy.Status.Phase == agentsv1alpha1.CommitPhaseSucceeded || commitCopy.Status.Phase == agentsv1alpha1.CommitPhaseFailed {
		log := parseConditions(remoteCommit, commitCopy)
		klog.Info(log.Messages())
		if commitCopy.Status.CompletionTime == nil {
			now := metav1.Now()
			commitCopy.Status.CompletionTime = &now
		}
	}
	klog.InfoS("DescribeCommit", "commit", klog.KObj(commit), "commitIDs", commit.Status.CommitID, "requestID", resp.Body.RequestId)
	return commitCopy, nil
}

func (p *PlmProvider) DeleteCommit(ctx context.Context, commit *agentsv1alpha1.Commit) error {
	commitID := commit.Status.CommitID
	req := client.DeleteCommitRequest{
		CommitId: tea.String(commitID),
		RegionId: tea.String(p.Region),
	}
	resp, err := p.Client.DeleteCommit(&req)
	if err != nil {
		klog.ErrorS(err, "DeleteCommit", "commit", klog.KObj(commit), "commitID", commitID)
		return err
	}
	if resp == nil || resp.StatusCode == nil || resp.Body == nil {
		return fmt.Errorf("resp is nil")
	}
	if *resp.StatusCode != 200 {
		return fmt.Errorf("resp status code is not 200")
	}
	if resp.Body.Success == nil || !*resp.Body.Success {
		return fmt.Errorf("resp body success is false")
	}
	klog.InfoS("DeleteCommit", "commit", klog.KObj(commit), "commitID", commitID, "requestID", resp.Body.RequestId)
	return err
}

func (p *PlmProvider) CreateCheckpoint(ctx context.Context, checkpoint *agentsv1alpha1.Checkpoint, instanceId string) (string, *ResponseBody, error) {
	var persistentContents []*string
	for _, v := range checkpoint.Spec.PersistentContents {
		persistentContents = append(persistentContents, tea.String(v))
	}
	req := client.CreateCheckpointRequest{
		// 一定要传入，主要解决重复调用时候的幂等问题
		ClientToken:        tea.String(string(checkpoint.UID)),
		InstanceId:         tea.String(instanceId),
		RegionId:           tea.String(p.Region),
		KeepRunning:        checkpoint.Spec.KeepRunning,
		PersistentContents: persistentContents,
	}
	resp, err := p.Client.CreateCheckpoint(&req)
	if err == nil && (resp == nil || resp.Body == nil || !tea.BoolValue(resp.Body.Success) || resp.Body.CheckpointId == nil) {
		return "", nil, fmt.Errorf("invalid response: %v", resp)
	}
	requestId := ""
	if resp != nil && resp.Body != nil {
		requestId = tea.StringValue(resp.Body.RequestId)
	}
	if err != nil {
		respBody, err1 := handleProviderRespError(err)
		if err1 != nil {
			return "", nil, err1
		}
		respBody.RequestId = requestId
		return "", respBody, err1
	}

	return *resp.Body.CheckpointId, nil, nil
}

func (p *PlmProvider) DescribeCheckpoint(ctx context.Context, checkpoint *agentsv1alpha1.Checkpoint) (*agentsv1alpha1.Checkpoint, *ResponseBody, error) {
	req := client.DescribeCheckpointsRequest{
		CheckpointIds: tea.StringSlice([]string{checkpoint.Status.CheckpointId}),
		RegionId:      tea.String(p.Region),
	}
	resp, err := p.Client.DescribeCheckpoints(&req)
	if err == nil && (resp == nil || resp.Body == nil || !tea.BoolValue(resp.Body.Success) || len(resp.Body.Checkpoints) == 0) {
		return nil, nil, fmt.Errorf("invalid response: %v", resp)
	}
	requestId := ""
	if resp != nil && resp.Body != nil {
		requestId = tea.StringValue(resp.Body.RequestId)
	}
	if err != nil {
		respBody, err1 := handleProviderRespError(err)
		if err1 != nil {
			return nil, nil, err1
		}
		respBody.RequestId = requestId
		return nil, respBody, err1
	}

	checkpointCopy := checkpoint.DeepCopy()
	var remoteCheckpoint *client.DescribeCheckpointsResponseBodyCheckpoints
	for _, c := range resp.Body.Checkpoints {
		if *c.CheckpointId == checkpoint.Status.CheckpointId {
			remoteCheckpoint = c
		}
	}

	now := metav1.Now()
	if remoteCheckpoint == nil {
		// complete phase
		checkpointCopy.Status.Phase = agentsv1alpha1.CheckpointFailed
		checkpointCopy.Status.Message = fmt.Sprintf("checkpoint(%s) not found", checkpoint.Status.CheckpointId)
		checkpointCopy.Status.CompletionTime = &now
		return checkpointCopy, nil, nil
	}
	switch *remoteCheckpoint.Status {
	case CheckpointStatusPending, CheckpointStatusCreating:
		checkpointCopy.Status.Phase = agentsv1alpha1.CheckpointCreating
	case CheckpointStatusAvailable, CheckpointStatusInUse:
		checkpointCopy.Status.Phase = agentsv1alpha1.CheckpointSucceeded
		checkpointCopy.Status.CompletionTime = &now
	case CheckpointStatusUnhealthy:
		checkpointCopy.Status.Phase = agentsv1alpha1.CheckpointFailed
		checkpointCopy.Status.CompletionTime = &now
	}
	klog.InfoS("DescribeCheckpoint success", "checkpoint", klog.KObj(checkpoint), "checkpointId", checkpoint.Status.CheckpointId, "requestID", requestId)
	return checkpointCopy, nil, nil
}

func (p *PlmProvider) DeleteCheckpoint(ctx context.Context, checkpoint *agentsv1alpha1.Checkpoint) (*ResponseBody, error) {
	checkpointId := checkpoint.Status.CheckpointId
	req := client.DeleteCheckpointRequest{
		CheckpointId: tea.String(checkpointId),
		RegionId:     tea.String(p.Region),
	}
	resp, err := p.Client.DeleteCheckpoint(&req)
	if err == nil && (resp == nil || resp.Body == nil || !tea.BoolValue(resp.Body.Success)) {
		return nil, fmt.Errorf("invalid response: %v", resp)
	}
	requestId := ""
	if resp != nil && resp.Body != nil {
		requestId = tea.StringValue(resp.Body.RequestId)
	}
	// 删除成功
	if err == nil {
		klog.InfoS("DeleteCheckpoint success", "checkpoint", klog.KObj(checkpoint), "checkpointId", checkpointId, "requestID", requestId)
		return nil, nil
	}
	respBody, err1 := handleProviderRespError(err)
	if err1 != nil {
		return nil, err1
	}
	// 404也表示删除成功了
	if respBody.Code == 404 {
		klog.InfoS("DeleteCheckpoint success(resp.code=404)", "checkpoint", klog.KObj(checkpoint), "checkpointId", checkpointId, "requestID", requestId)
		return nil, nil
	}
	respBody.RequestId = requestId
	return respBody, nil
}

func handleProviderRespError(err error) (*ResponseBody, error) {
	apiErr, ok := err.(*tea.SDKError)
	if !ok {
		return nil, err
	}
	errorCode := tea.StringValue(apiErr.Code)
	errMsg := tea.StringValue(apiErr.Message)
	httpCode := tea.IntValue(apiErr.StatusCode)
	if errorCode == "" || errMsg == "" || httpCode == 0 {
		return nil, err
	}
	return &ResponseBody{Code: httpCode, Reason: errorCode, Message: errMsg}, nil
}
