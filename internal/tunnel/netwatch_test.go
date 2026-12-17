package tunnel

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestWatchLANIPChangesDetectsSwitchAndStopsOnCancel(t *testing.T) {
	seq := [][]string{
		{"192.168.1.10"},
		{"192.168.1.10"}, // unchanged -> no callback
		{"10.0.0.5"},     // switched Wi-Fi -> callback #1
		{"10.0.0.5"},     // unchanged -> no callback
		{},               // disconnected -> callback #2
	}
	var mu sync.Mutex
	idx := 0
	listFn := func() []string {
		mu.Lock()
		defer mu.Unlock()
		cur := seq[idx]
		if idx < len(seq)-1 {
			idx++
		}
		return cur
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type changeEv struct {
		prev []string
		next []string
	}
	evCh := make(chan changeEv, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchLANIPChangesWith(ctx, 10*time.Millisecond, listFn, func(prev, next []string) {
			evCh <- changeEv{prev: prev, next: next}
		})
	}()

	var events []changeEv
	timeout := time.After(2 * time.Second)
	for len(events) < 2 {
		select {
		case ev := <-evCh:
			events = append(events, ev)
		case <-timeout:
			t.Fatalf("timed out waiting for 2 IP change events, got %+v", events)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("WatchLANIPChanges did not exit after cancel")
	}

	if !slices.Equal(events[0].prev, []string{"192.168.1.10"}) || !slices.Equal(events[0].next, []string{"10.0.0.5"}) {
		t.Fatalf("unexpected event[0]: %+v", events[0])
	}
	if !slices.Equal(events[1].prev, []string{"10.0.0.5"}) || len(events[1].next) != 0 {
		t.Fatalf("unexpected event[1]: %+v", events[1])
	}
}
