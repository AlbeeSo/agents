package openapi

import (
	"fmt"
	"os"

	openapiutil "github.com/alibabacloud-go/darabonba-openapi/v2/utils"
	endpointutil "github.com/alibabacloud-go/endpoint-util/service"
	"github.com/alibabacloud-go/tea/tea"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/openapi/credentials"
	"gitlab.alibaba-inc.com/serverlessinfra/acs-sdk-go/v2/client"
	"k8s.io/klog/v2"

	"github.com/openkruise/agents/pkg/utils/webhookutils"
)

type Client interface {
	// commit
	CreateCommit(tmpReq *client.CreateCommitRequest) (_result *client.CreateCommitResponse, _err error)
	DescribeCommits(request *client.DescribeCommitsRequest) (_result *client.DescribeCommitsResponse, _err error)
	DeleteCommit(request *client.DeleteCommitRequest) (_result *client.DeleteCommitResponse, _err error)

	// checkpoint
	CreateCheckpoint(request *client.CreateCheckpointRequest) (_result *client.CreateCheckpointResponse, _err error)
	DescribeCheckpoints(request *client.DescribeCheckpointsRequest) (_result *client.DescribeCheckpointsResponse, _err error)
	DeleteCheckpoint(request *client.DeleteCheckpointRequest) (_result *client.DeleteCheckpointResponse, _err error)
}

func DefaultConfig() *openapiutil.Config {
	region := utils.GetRegionFromEnv()
	acsEndpointType := os.Getenv("ENDPOINT_TYPE")
	if acsEndpointType == "" {
		acsEndpointType = "regional"
	}
	acsNetwork := os.Getenv("NETWORK")
	if acsNetwork == "" {
		acsNetwork = "vpc"
	}

	ua := os.Getenv("UA")
	if ua == "" {
		ua = fmt.Sprintf("commit/%s", webhookutils.GetVersion())
	}
	// "acc-vpc-pre.cn-hangzhou.aliyuncs.com"
	endpoint := os.Getenv("ENDPOINT")
	if endpoint == "" {
		endpointTmp, err := endpointutil.GetEndpointRules(tea.String("acc"), tea.String(region), tea.String(acsEndpointType), tea.String(acsNetwork), tea.String(""))
		if err != nil {
			klog.ErrorS(err, "GetEndpointRules failed")
			return nil
		}
		endpoint = tea.StringValue(endpointTmp)
	}
	klog.InfoS("openapi", "endpoint", endpoint, "region", region, "ua", ua)
	return &openapiutil.Config{
		UserAgent: &ua,
		Endpoint:  &endpoint,
		RegionId:  tea.String(region),
	}
}
func CreateAcsClient() (_result *client.Client, _err error) {
	config := DefaultConfig()
	cred, err := credentials.NewManagedTokenCredential()
	if err != nil {
		klog.ErrorS(err, "NewManagedTokenCredential failed")
		return nil, err
	}
	config.Credential = cred
	_result, _err = client.NewClient(config)
	return _result, _err
}
