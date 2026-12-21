package dispatch

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/bktrung/brokerkit/internal/clock"
)

func TestPoolRunsAllWork(t *testing.T) {
	pool, err := NewPool(context.Background(), 4, 8)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	count := 0
	for range 20 {
		if err := pool.Submit(context.Background(), Work{Run: func(context.Context) { mu.Lock(); count++; mu.Unlock() }}); err != nil {
			t.Fatal(err)
		}
	}
	pool.Close()
	if count != 20 {
		t.Fatalf("completed work = %d, want 20", count)
	}
}

func TestMaxOrderedBufferEntriesMatchesWorkSize(t *testing.T) {
	want := int((64 << 20) / unsafe.Sizeof(Work{}))
	if MaxOrderedBufferEntries != want || MaxOrderedBufferEntries <= 0 {
		t.Fatalf("MaxOrderedBufferEntries = %d, want %d", MaxOrderedBufferEntries, want)
	}
	if unsafe.Sizeof(Work{}) != 32 {
		t.Fatalf("unsafe.Sizeof(Work{}) = %d, want 32", unsafe.Sizeof(Work{}))
	}
}

func TestPoolValidationFreeSignalAndClosedSubmit(t *testing.T) {
	if _, err := NewPool(context.Background(), 0, 1); err == nil {
		t.Fatal("zero concurrency must fail")
	}
	var parent context.Context
	nilParentPool, err := NewPool(parent, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	nilParentPool.Close()
	p, err := NewPool(context.Background(), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	if err := p.Submit(context.Background(), Work{Run: func(context.Context) { <-release }}); err != nil {
		t.Fatal(err)
	}
	if p.Free() {
		t.Fatal("pool reported free while an accepted item was unfinished")
	}
	close(release)
	waitForFreeSignal(t, p)
	p.Close()
	if err := p.Submit(context.Background(), Work{Run: func(context.Context) {}}); err == nil {
		t.Fatal("submit after close must fail")
	}
	if err := p.Submit(context.Background(), Work{}); err == nil {
		t.Fatal("nil work must fail")
	}
}

func TestPoolFreeTracksAcceptedWorkAndNeverBlocksSubmit(t *testing.T) {
	p, err := NewPool(context.Background(), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if !p.Free() {
		t.Fatal("new pool must report free")
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := p.Submit(context.Background(), Work{Run: func(context.Context) {
		close(started)
		<-release
	}}); err != nil {
		t.Fatal(err)
	}
	<-started
	if p.Free() {
		t.Fatal("pool reported free with one accepted item unfinished")
	}

	// A submit made while Free reports true must not block: the count it is
	// derived from is what bounds the queue, not the workers' progress.
	close(release)
	waitForFreeSignal(t, p)
	if !p.Free() {
		t.Fatal("pool did not report free after its only item finished")
	}
	done := make(chan error, 1)
	go func() {
		done <- p.Submit(context.Background(), Work{Run: func(context.Context) {}})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-clock.NewReal().Timer(5 * time.Second).C:
		t.Fatal("Submit blocked while Free reported true")
	}
}

func TestPoolSubmitHonorsCancellationWhenQueueIsFull(t *testing.T) {
	p, err := NewPool(context.Background(), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := p.Submit(context.Background(), Work{Run: func(context.Context) { close(started); <-release }}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := p.Submit(context.Background(), Work{Run: func(context.Context) {}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Submit(ctx, Work{Run: func(context.Context) {}}); err == nil {
		t.Fatal("full queue submit must respect cancellation")
	}
	close(release)
	p.Close()
	p.Close()
}

func TestPoolNilOperations(t *testing.T) {
	var pool *Pool
	if err := pool.Submit(context.Background(), Work{}); err == nil {
		t.Fatal("nil pool submit must fail")
	}
	if pool.Free() {
		t.Fatal("nil pool must not report free")
	}
	if pool.FreeSignal() != nil {
		t.Fatal("nil pool must not expose a wake-up channel")
	}
	pool.Close()
}

func TestPoolSubmitCancellationPaths(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	pool, err := NewPool(parent, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), Work{Run: func(context.Context) {
		close(started)
		<-release
	}}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := pool.Submit(context.Background(), Work{Run: func(context.Context) {}}); err != nil {
		t.Fatal(err)
	}
	cancelParent()
	if err := pool.Submit(context.Background(), Work{Run: func(context.Context) {}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit() after parent cancellation = %v, want context canceled", err)
	}
	if pool.Free() {
		t.Fatal("pool reported free while two accepted items were unfinished")
	}
	close(release)
	pool.Close()

	resized, err := NewPool(context.Background(), 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	var resizedRuns atomic.Int32
	for range 2 {
		if err := resized.Submit(context.Background(), Work{Run: func(context.Context) { resizedRuns.Add(1) }}); err != nil {
			t.Fatal(err)
		}
	}
	resized.Close()
	if got, want := resizedRuns.Load(), int32(2); got != want {
		t.Fatalf("resized pool runs = %d, want %d", got, want)
	}
}

func TestPoolSubmitReturnsClosedDuringClose(t *testing.T) {
	pool, err := NewPool(context.Background(), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := pool.Submit(context.Background(), Work{Run: func(context.Context) {
		close(started)
		<-release
	}}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := pool.Submit(context.Background(), Work{Run: func(context.Context) {}}); err != nil {
		t.Fatal(err)
	}
	submitDone := make(chan error, 1)
	go func() {
		submitDone <- pool.Submit(context.Background(), Work{Run: func(context.Context) {}})
	}()
	for i := range 100000 {
		pool.mu.Lock()
		active := pool.active
		pool.mu.Unlock()
		if active > 0 {
			break
		}
		if i == 99999 {
			t.Fatal("blocked submit did not reach the pool")
		}
		runtime.Gosched()
	}
	closeDone := make(chan struct{})
	go func() {
		pool.Close()
		close(closeDone)
	}()
	<-pool.closing
	if err := <-submitDone; err == nil || err.Error() != "dispatch: pool is closed" {
		t.Fatalf("blocked Submit() error = %v, want pool closed", err)
	}
	close(release)
	<-closeDone
}

func waitForFreeSignal(t *testing.T, p *Pool) {
	t.Helper()
	select {
	case <-p.FreeSignal():
	case <-clock.NewReal().Timer(5 * time.Second).C:
		t.Fatal("no free signal after an item finished")
	}
}
