package dropengine

import "sync"

// FanOutByTransport executes fn across items while preserving original slice order:
// non-Tailcat (LAN HTTP) items run concurrently, whereas Tailcat items run sequentially
// on a single goroutine so they never collide over the primary client WireGuard key on DERP.
func FanOutByTransport[T any, R any](items []T, isTailcat func(T) bool, fn func(T) R) []R {
	if len(items) == 0 {
		return nil
	}
	results := make([]R, len(items))
	var (
		wg         sync.WaitGroup
		tailcatIdx []int
	)
	for i, item := range items {
		if isTailcat != nil && isTailcat(item) {
			tailcatIdx = append(tailcatIdx, i)
			continue
		}
		wg.Add(1)
		go func(idx int, it T) {
			defer wg.Done()
			results[idx] = fn(it)
		}(i, item)
	}
	if len(tailcatIdx) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, idx := range tailcatIdx {
				results[idx] = fn(items[idx])
			}
		}()
	}
	wg.Wait()
	return results
}
