package fake

import (
	"github.com/alibabacloud-go/tea/dara"
	"github.com/alibabacloud-go/tea/tea"

	sdk "gitlab.alibaba-inc.com/serverlessinfra/acs-inner-sdk-go/client"
)

type FakeOpenApiClient struct {
	MatchData map[string]string
	// instanceID, imcID,  []diskID
	DiskData map[string]map[string][]string
}

func (client *FakeOpenApiClient) MatchImageCachesWithOptions(req *sdk.MatchImageCachesRequest, runtime *dara.RuntimeOptions) (_result *sdk.MatchImageCachesResponse, _err error) {
	if len(req.Images) == 1 && *req.Images[0] == "" {
		return nil, &tea.SDKError{
			Code:       tea.String("InvalidParameter"),
			StatusCode: tea.Int(400),
			Message:    tea.String("code: 400, The specified parameter Image is not valid. request id: xxx"),
		}
	}
	_result = &sdk.MatchImageCachesResponse{
		StatusCode: tea.Int32(200),
		Body: &sdk.MatchImageCachesResponseBody{
			RequestId: tea.String("xxxx"),
		},
	}
	for _, reqImg := range req.Images {
		image := reqImg
		value := client.MatchData[*image]
		// 未匹配
		if len(value) == 0 {
			continue
		}

		_result.Body.ImageCacheModels = append(_result.Body.ImageCacheModels, &sdk.MatchImageCachesResponseBodyImageCacheModels{
			ImageCacheId: tea.String(value),
			Images:       tea.StringSlice([]string{*image}),
			Size:         tea.Int32(1),
		})
	}

	return _result, nil
}

func (client *FakeOpenApiClient) CreateImageCacheDeviceWithOptions(req *sdk.CreateImageCacheDeviceRequest, runtime *dara.RuntimeOptions) (_result *sdk.CreateImageCacheDeviceResponse, _err error) {
	if req.ImageCacheId == nil {
		return nil, &tea.SDKError{
			Code:       tea.String("InvalidParameter"),
			StatusCode: tea.Int(400),
			Message:    tea.String("code: 400, The specified parameter ImageCacheId is not valid. request id: xxx"),
		}
	}
	imcDisk := client.DiskData[*req.InstanceId]
	if imcDisk == nil {
		return nil, &tea.SDKError{
			Code:       tea.String("InvalidParameter"),
			StatusCode: tea.Int(400),
			Message:    tea.String("code: 400, The specified parameter ImageCacheId is not valid. request id: xxx"),
		}
	}
	disk := ""
	for imc, disks := range imcDisk {
		if *req.ImageCacheId == imc && len(disks) > 0 {
			disk = disks[0]
			break
		} else {
			disk = "mock-disk"
		}
	}
	_result = &sdk.CreateImageCacheDeviceResponse{
		StatusCode: tea.Int32(200),
		Body: &sdk.CreateImageCacheDeviceResponseBody{
			ImageCacheDevice: &sdk.CreateImageCacheDeviceResponseBodyImageCacheDevice{
				DeviceId:   tea.String(disk),
				DeviceType: tea.String("CloudDisk"),
			},
			RequestId: tea.String("xxxx"),
		},
	}
	return
}

func (client *FakeOpenApiClient) DeleteImageCacheDeviceWithOptions(req *sdk.DeleteImageCacheDeviceRequest, runtime *dara.RuntimeOptions) (_result *sdk.DeleteImageCacheDeviceResponse, _err error) {
	if req.DeviceId == nil {
		return nil, &tea.SDKError{
			Code:       tea.String("InvalidParameter"),
			StatusCode: tea.Int(400),
			Message:    tea.String("code: 400, The specified parameter DeviceId is not valid. request id: xxx"),
		}
	}
	for _, imcDisk := range client.DiskData {
		for imc, disks := range imcDisk {
			for _, disk := range disks {
				if *req.DeviceId == disk {
					delete(imcDisk, imc)
				}
			}
		}
	}
	_result = &sdk.DeleteImageCacheDeviceResponse{
		StatusCode: tea.Int32(200),
		Body: &sdk.DeleteImageCacheDeviceResponseBody{
			RequestId: tea.String("xxxx"),
		},
	}
	return
}

func (client *FakeOpenApiClient) ListImageCacheDevicesWithOptions(request *sdk.ListImageCacheDevicesRequest, runtime *dara.RuntimeOptions) (_result *sdk.ListImageCacheDevicesResponse, _err error) {

	data := client.DiskData[*request.InstanceId]
	if data == nil {
		return &sdk.ListImageCacheDevicesResponse{
			StatusCode: tea.Int32(200),
			Body: &sdk.ListImageCacheDevicesResponseBody{
				RequestId: tea.String("xxx"),
			},
		}, nil
	}
	_result = &sdk.ListImageCacheDevicesResponse{
		StatusCode: tea.Int32(200),
		Body: &sdk.ListImageCacheDevicesResponseBody{
			RequestId: tea.String("xxx"),
		},
	}
	for imc, disks := range data {
		for _, disk := range disks {
			_result.Body.ImageCacheDevices = append(_result.Body.ImageCacheDevices, &sdk.ListImageCacheDevicesResponseBodyImageCacheDevices{
				DeviceId:     tea.String(disk),
				DeviceType:   tea.String("CloudDisk"),
				ImageCacheId: tea.String(imc),
			})
		}
	}
	return
}
func NewFakeOpenApiClient(matchData map[string]string, diskData map[string]map[string][]string) *FakeOpenApiClient {
	return &FakeOpenApiClient{
		MatchData: matchData,
		DiskData:  diskData,
	}
}
