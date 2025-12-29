package job

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/url"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/klog/v2"
)

const (
	// unixProtocol is the network protocol of unix socket.
	unixProtocol         = "unix"
	maxBackoffDelay      = 3 * time.Second
	baseBackoffDelay     = 100 * time.Millisecond
	minConnectionTimeout = 5 * time.Second

	kubernetesPodNameLabel      = "io.kubernetes.pod.name"
	kubernetesPodNamespaceLabel = "io.kubernetes.pod.namespace"
	kubernetesPodUIDLabel       = "io.kubernetes.pod.uid"
)

var (
	connectionTimeout = 10 * time.Second
)

func init() {
	flag.DurationVar(&connectionTimeout, "connection-timeout", connectionTimeout, "Timeout for connecting to containerd.")
}

type CRIClient struct {
	conn          *grpc.ClientConn
	runtimeClient runtimeapi.RuntimeServiceClient
}

func NewCRIClient(endpoint string) (*CRIClient, error) {
	addr, dialer, err := getAddressAndDialer(endpoint)
	if err != nil {
		return nil, err
	}

	var dialOpts []grpc.DialOption
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(dialer))

	connParams := grpc.ConnectParams{
		Backoff: backoff.DefaultConfig,
	}
	connParams.MinConnectTimeout = minConnectionTimeout
	connParams.Backoff.BaseDelay = baseBackoffDelay
	connParams.Backoff.MaxDelay = maxBackoffDelay
	dialOpts = append(dialOpts,
		grpc.WithConnectParams(connParams),
	)
	ctx, cancel := context.WithTimeout(context.Background(), connectionTimeout)
	defer cancel()
	conn, err := grpc.DialContext(ctx, addr, dialOpts...)
	if err != nil {
		klog.ErrorS(err, "Connect remote runtime failed", "address", addr)
		return nil, err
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
	// add label selector to ensure correct sandbox
	resp, err := c.runtimeClient.ListContainers(ctx, &runtimeapi.ListContainersRequest{
		Filter: &runtimeapi.ContainerFilter{
			Id: containerID,
			LabelSelector: map[string]string{
				kubernetesPodNameLabel:      Config().CommitPodName(),
				kubernetesPodNamespaceLabel: Config().CommitPodNamespace(),
				kubernetesPodUIDLabel:       Config().CommitPodUID(),
			},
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

func getAddressAndDialer(endpoint string) (string, func(ctx context.Context, addr string) (net.Conn, error), error) {
	protocol, addr, err := parseEndpointWithFallbackProtocol(endpoint, unixProtocol)
	if err != nil {
		return "", nil, err
	}
	if protocol != unixProtocol {
		return "", nil, fmt.Errorf("only support unix socket endpoint")
	}

	return addr, dial, nil
}

func dial(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, unixProtocol, addr)
}

func parseEndpointWithFallbackProtocol(endpoint string, fallbackProtocol string) (protocol string, addr string, err error) {
	if protocol, addr, err = parseEndpoint(endpoint); err != nil && protocol == "" {
		fallbackEndpoint := fallbackProtocol + "://" + endpoint
		protocol, addr, err = parseEndpoint(fallbackEndpoint)
		if err == nil {
			klog.InfoS("Using this endpoint is deprecated, please consider using full URL format", "endpoint", endpoint, "URL", fallbackEndpoint)
		}
	}
	return
}

func parseEndpoint(endpoint string) (string, string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", "", err
	}

	switch u.Scheme {
	case "tcp":
		return "tcp", u.Host, nil

	case "unix":
		return "unix", u.Path, nil

	case "":
		return "", "", fmt.Errorf("using %q as endpoint is deprecated, please consider using full url format", endpoint)

	default:
		return u.Scheme, "", fmt.Errorf("protocol %q not supported", u.Scheme)
	}
}
