package job

import (
	"testing"
)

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