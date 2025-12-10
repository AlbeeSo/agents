package job

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type CRIClient struct {
	conn          *grpc.ClientConn
	runtimeClient runtimeapi.RuntimeServiceClient
}

func NewCRIClient(endpoint string) (*CRIClient, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to CRI endpoint: %w", err)
	}

	return &CRIClient{
		conn:          conn,
		runtimeClient: runtimeapi.NewRuntimeServiceClient(conn),
	}, nil
}

func (c *CRIClient) Close() error {
	return c.conn.Close()
}

func (c *CRIClient) GetSandboxID(ctx context.Context, containerID string) (string, error) {
	resp, err := c.runtimeClient.ListContainers(ctx, &runtimeapi.ListContainersRequest{
		Filter: &runtimeapi.ContainerFilter{
			Id: containerID,
		},
	})
	if err != nil {
		return "", fmt.Errorf("failed to list containers: %w", err)
	}

	if len(resp.Containers) == 0 {
		return "", fmt.Errorf("container %s not found", containerID)
	}

	return resp.Containers[0].PodSandboxId, nil
}

func GetSandboxID(containerID string) (string, error) {
	client, err := NewCRIClient(Config().ContainerdSock())
	if err != nil {
		return "", err
	}
	defer client.Close()

	sandboxID, err := client.GetSandboxID(context.Background(), containerID)
	if err != nil {
		return "", err
	}
	return sandboxID, nil
}
