package job

import (
	"context"
	"testing"
)

func TestParseEndpoint(t *testing.T) {
	tests := []struct {
		name             string
		endpoint         string
		expectedProtocol string
		expectedAddr     string
		expectError      bool
	}{
		{
			name:             "valid unix socket",
			endpoint:         "unix:///var/run/containerd.sock",
			expectedProtocol: "unix",
			expectedAddr:     "/var/run/containerd.sock",
			expectError:      false,
		},
		{
			name:             "valid tcp endpoint",
			endpoint:         "tcp://localhost:8080",
			expectedProtocol: "tcp",
			expectedAddr:     "localhost:8080",
			expectError:      false,
		},
		{
			name:             "relative path without protocol",
			endpoint:         "/var/run/containerd.sock",
			expectedProtocol: "",
			expectedAddr:     "",
			expectError:      true,
		},
		{
			name:             "invalid protocol",
			endpoint:         "grpc:///var/run/containerd.sock",
			expectedProtocol: "grpc",
			expectedAddr:     "",
			expectError:      true,
		},
		{
			name:             "malformed url",
			endpoint:         "://invalid-url",
			expectedProtocol: "",
			expectedAddr:     "",
			expectError:      true, // This will error in parseEndpoint before fallback
		},
		{
			name:             "empty endpoint",
			endpoint:         "",
			expectedProtocol: "",
			expectedAddr:     "",
			expectError:      true, // empty endpoint will cause an error in parseEndpoint
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			protocol, addr, err := parseEndpoint(tt.endpoint)
			if tt.expectError {
				if err == nil {
					t.Errorf("Expected error for endpoint %s, got nil", tt.endpoint)
				}
			} else {
				if err != nil {
					t.Errorf("Unexpected error for endpoint %s: %v", tt.endpoint, err)
				}
				if protocol != tt.expectedProtocol {
					t.Errorf("Expected protocol %s, got %s", tt.expectedProtocol, protocol)
				}
				if addr != tt.expectedAddr {
					t.Errorf("Expected addr %s, got %s", tt.expectedAddr, addr)
				}
			}
		})
	}
}

func TestGetAddressAndDialer(t *testing.T) {
	tests := []struct {
		name        string
		endpoint    string
		expectError bool
	}{
		{
			name:        "valid unix socket",
			endpoint:    "unix:///var/run/containerd.sock",
			expectError: false,
		},
		{
			name:        "tcp endpoint should fail at protocol validation",
			endpoint:    "tcp://localhost:8080",
			expectError: true, // Will pass parsing but fail at protocol validation (only unix allowed)
		},
		{
			name:        "invalid protocol",
			endpoint:    "grpc:///var/run/containerd.sock",
			expectError: true,
		},
		{
			name:        "malformed url",
			endpoint:    "://invalid-url",
			expectError: false, // This will actually work due to fallback to unix protocol
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, dialer, err := getAddressAndDialer(tt.endpoint)
			if tt.expectError {
				if err == nil {
					t.Errorf("Expected error for endpoint %s, got nil", tt.endpoint)
				}
				if dialer != nil {
					t.Errorf("Expected nil dialer on error, got non-nil dialer function")
				}
				if addr != "" {
					t.Errorf("Expected empty addr on error, got %s", addr)
				}
			} else {
				if err != nil {
					t.Errorf("Unexpected error for endpoint %s: %v", tt.endpoint, err)
				}
				if dialer == nil {
					t.Errorf("Expected non-nil dialer, got nil")
				}
				if addr == "" {
					t.Errorf("Expected non-empty addr, got empty string")
				}

				// Test that the dialer function has the correct signature
				// Note: We can't actually dial without a real socket
				ctx := context.Background()
				if dialer != nil {
					// Just check that the function exists and has correct signature
					_ = func() {
						// This would fail in real dialing, but we're just checking function signature
						_, _ = dialer(ctx, addr)
					}
				}
			}
		})
	}
}

func parseEndpointWithFallbackProtocolForTest(endpoint string) (string, string, error) {
	return parseEndpointWithFallbackProtocol(endpoint, "unix")
}

func TestParseEndpointWithFallbackProtocol(t *testing.T) {
	// Test the fallback functionality by creating a wrapper function to access the internal function
	// This tests the fallback mechanism where if parsing fails, it tries with the fallback protocol

	tests := []struct {
		name             string
		endpoint         string
		expectedProtocol string
		expectedAddr     string
		expectError      bool
	}{
		{
			name:             "valid unix socket with protocol",
			endpoint:         "unix:///var/run/containerd.sock",
			expectedProtocol: "unix",
			expectedAddr:     "/var/run/containerd.sock",
			expectError:      false,
		},
		{
			name:             "valid tcp socket with protocol",
			endpoint:         "tcp://localhost:8080",
			expectedProtocol: "tcp",
			expectedAddr:     "localhost:8080",
			expectError:      false,
		},
		{
			name:             "path without protocol gets unix prefix (fallback behavior)",
			endpoint:         "/var/run/containerd.sock",
			expectedProtocol: "unix",
			expectedAddr:     "/var/run/containerd.sock",
			expectError:      false,
		},
		{
			name:             "malformed url gets fixed with fallback",
			endpoint:         "://invalid-url",
			expectedProtocol: "unix", // Will be converted to unix://://invalid-url
			expectedAddr:     "//invalid-url",
			expectError:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			protocol, addr, err := parseEndpointWithFallbackProtocolForTest(tt.endpoint)
			if tt.expectError {
				if err == nil {
					t.Errorf("Expected error for endpoint %s, got nil", tt.endpoint)
				}
			} else {
				if err != nil {
					t.Errorf("Unexpected error for endpoint %s: %v", tt.endpoint, err)
				}
				if protocol != tt.expectedProtocol {
					t.Errorf("Expected protocol %s, got %s", tt.expectedProtocol, protocol)
				}
				if addr != tt.expectedAddr {
					t.Errorf("Expected addr %s, got %s", tt.expectedAddr, addr)
				}
			}
		})
	}
}

func TestNewCRIClient(t *testing.T) {
	// This test would require a running containerd endpoint
	// For unit testing purposes, we'll test with a fake endpoint
	// that we know will fail, just to test the error handling
	client, err := NewCRIClient("fake-endpoint:0000")
	if err == nil {
		t.Errorf("Expected error when connecting to fake endpoint, got nil")
		if client != nil {
			client.Close()
		}
	}

	if client != nil {
		t.Errorf("Expected nil client when connection fails, got %v", client)
	}
}

func TestGetSandboxID(t *testing.T) {
	// Since GetSandboxID relies on a real containerd connection,
	// we can only test the error case in a unit test
	_, err := GetSandboxID("fake-container-id")
	if err == nil {
		t.Errorf("Expected error when getting sandbox ID from fake container, got nil")
	}
}

// Test for the CRIClient methods when client is properly initialized
// Note: These tests would require a running containerd instance to pass
func TestCRIClient_Close(t *testing.T) {
	// We can't properly test this without a real connection
	// Just ensure the method exists and signature is correct
	client, err := NewCRIClient("fake-endpoint:0000")
	if err == nil && client != nil {
		// If we somehow got a client, test that Close method exists
		err := client.Close()
		// We expect an error here since it's a fake connection
		_ = err
	}
}
