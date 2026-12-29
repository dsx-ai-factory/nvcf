package pubsub

import (
	"context"
	"os"
	"testing"
)

const (
	testProjectID    = "test-project"
	testEndpoint     = "127.0.0.1:8681"
	testEmulatorHost = "127.0.0.1:8682"
	emulatorEnvName  = "PUBSUB_EMULATOR_HOST"
)

func TestNewClientWithEndpoint(t *testing.T) {
	// Setting the ambient emulator avoids ADC lookup while cfg.EmulatorHost
	// remains empty, so the endpoint option branch is exercised without RPCs.
	const ambientEmulator = "127.0.0.1:8680"
	t.Setenv(emulatorEnvName, ambientEmulator)

	client, err := NewClient(context.Background(), Config{
		ProjectID: testProjectID,
		Endpoint:  testEndpoint,
	})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()

	if got, ok := os.LookupEnv(emulatorEnvName); !ok || got != ambientEmulator {
		t.Fatalf("%s = %q, %v; want %q, true", emulatorEnvName, got, ok, ambientEmulator)
	}
}

func TestNewClientEmulatorRestoresUnsetEnv(t *testing.T) {
	// t.Setenv registers restoration of the original value; then unset the
	// variable so NewClient observes it as initially absent.
	t.Setenv(emulatorEnvName, "cleanup-placeholder")
	if err := os.Unsetenv(emulatorEnvName); err != nil {
		t.Fatalf("unset %s: %v", emulatorEnvName, err)
	}
	if _, ok := os.LookupEnv(emulatorEnvName); ok {
		t.Fatalf("%s is still set before NewClient", emulatorEnvName)
	}

	client, err := NewClient(context.Background(), Config{
		ProjectID:    testProjectID,
		EmulatorHost: testEmulatorHost,
	})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()

	if got, ok := os.LookupEnv(emulatorEnvName); ok {
		t.Fatalf("NewClient() left %s = %q, want unset", emulatorEnvName, got)
	}
}

func TestNewClientEmulatorRestoresExistingEnv(t *testing.T) {
	const original = "127.0.0.1:8680"
	t.Setenv(emulatorEnvName, original)

	client, err := NewClient(context.Background(), Config{
		ProjectID:    testProjectID,
		EmulatorHost: testEmulatorHost,
	})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()

	if got, ok := os.LookupEnv(emulatorEnvName); !ok || got != original {
		t.Fatalf("NewClient() left %s = %q, %v; want %q, true", emulatorEnvName, got, ok, original)
	}
}
