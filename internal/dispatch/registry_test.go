package dispatch

import (
	"context"
	"errors"
	"testing"
)

func TestRegistryWaitsForEveryAcceptedPiece(t *testing.T) {
	var registry Registry
	if registry.Len() != 0 || registry.WaitZero(context.Background()) != nil {
		t.Fatal("zero registry is not empty")
	}
	registry.Add()
	registry.Add()
	registry.Done()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := registry.WaitZero(ctx); registry.Len() != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitZero(cancelled) = %v with %d held", err, registry.Len())
	}
	done := make(chan error, 1)
	go func() { done <- registry.WaitZero(context.Background()) }()
	registry.Done()
	if err := <-done; err != nil {
		t.Fatalf("WaitZero() = %v", err)
	}
}
