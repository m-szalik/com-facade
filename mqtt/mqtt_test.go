package mqtt

import (
	"context"
	"testing"
	"time"

	"github.com/m-szalik/com-facade"
)

func TestNewFacade(t *testing.T) {
	ctx := context.Background()
	clientID := "test-client"

	f := NewFacade(ctx, clientID)
	if f == nil {
		t.Fatal("NewFacade returned nil")
	}

	// Test if it implements the interface
	var _ com.Facade = f
}

func TestPublish_OptsInit(t *testing.T) {
	ctx := context.Background()
	f := NewFacade(ctx, "test-client").(*Facade)

	if f.opts == nil {
		t.Fatal("f.opts is nil, NewFacade failed to initialize it")
	}

	if f.opts.defaultMessageSerializer == nil {
		t.Fatal("defaultMessageSerializer is nil")
	}

	// Try to publish - should not panic even if connection fails later
	// (it might return error because not connected, but should not crash)
	ctxWithTimeout, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	err := f.Publish(ctxWithTimeout, "test/topic", 0, false, map[string]string{"foo": "bar"})
	// We expect an error because we are not connected, but we want to ensure no panic
	if err == nil {
		t.Log("Publish succeeded (unexpectedly, maybe broker is running?)")
	} else {
		t.Logf("Publish returned expected error: %v", err)
	}
}
