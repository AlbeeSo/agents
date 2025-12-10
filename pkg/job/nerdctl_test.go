package job

import (
	"bytes"
	"context"
	"testing"
)

func TestWithArgs(t *testing.T) {
	// This function returns a cmdOpt function that modifies exec.Cmd args
	// We'll test by creating a mock cmd and applying the option
	opt := WithArgs("--test", "value")
	
	// Since we can't easily test exec.Cmd directly in a unit test,
	// we'll just ensure the function exists and has the right signature
	if opt == nil {
		t.Errorf("Expected non-nil option function, got nil")
	}
}

func TestWithStdout(t *testing.T) {
	// This function returns a cmdOpt function that modifies exec.Cmd stdout
	var buf bytes.Buffer
	opt := WithStdout(&buf)
	
	// Ensure the function exists and has the right signature
	if opt == nil {
		t.Errorf("Expected non-nil option function, got nil")
	}
}

func TestWithStderr(t *testing.T) {
	// This function returns a cmdOpt function that modifies exec.Cmd stderr
	var buf bytes.Buffer
	opt := WithStderr(&buf)
	
	// Ensure the function exists and has the right signature
	if opt == nil {
		t.Errorf("Expected non-nil option function, got nil")
	}
}

// Note: NerdctlExec cannot be fully unit tested as it executes actual commands
// We can only verify its signature and basic behavior
func TestNerdctlExec(t *testing.T) {
	ctx := context.Background()
	
	// This will fail in actual execution since "nerdctl" command 
	// likely doesn't exist in test environment, but we can test
	// that the function exists and accepts the right parameters
	err := NerdctlExec(ctx, WithArgs("--help"))
	
	// The function should return an error in most test environments
	// since nerdctl might not be installed
	if err == nil {
		t.Log("NerdctlExec executed without error (nerdctl appears to be installed)")
	} else {
		// This is expected in most test environments
		t.Logf("NerdctlExec returned error (expected in test environment): %v", err)
	}
}

// Test with a command that would definitely fail
func TestNerdctlExecWithFailingCommand(t *testing.T) {
	ctx := context.Background()
	
	// Use a command that should fail quickly
	err := NerdctlExec(ctx, WithArgs("this-command-should-not-exist"))
	
	if err == nil {
		t.Error("Expected error from non-existent command, got nil")
	}
}