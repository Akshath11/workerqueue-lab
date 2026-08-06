// mode_direct.go — pure workqueue mechanics, no apiserver.
//
// A generator floods the queue with keys drawn from a TINY pool
// (default: 20 keys at 50,000 enqueues/sec). Almost every Add() lands on a
// key that is already dirty or processing — which is exactly what makes
// [DEDUP] and [REQUEUE-WHILE-PROCESSING] fire constantly.
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"time"
)

func runDirect(ctx context.Context, q *observableQueue, st *stats) {
	log.Printf("[SETUP] mode=direct rate=%d/s keys=%d workers=%d work=%dms fail=%.0f%% | full-fidelity logs for key %s, others sampled 1/%d | [STATS] every 2s is exact",
		*rate, *numKeys, *workers, *workMS, *failRate*100, watchKey, *logSample)
	log.Printf("[SETUP] tip: slow-motion run for reading every line: --mode=direct --rate=30 --keys=3 --work-ms=300 --fail-rate=0.3 --log-sample=1")

	go runStatsPrinter(ctx, q, st, false)

	// Paced generator: a 50k/sec rate is one Add every 20µs — far below
	// timer granularity — so we accumulate fractional work per 10ms tick.
	// The AVERAGE rate is exact for any --rate value.
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		acc := 0.0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			acc += float64(*rate) / 100 // ticks per second = 100
			n := int(acc)
			acc -= float64(n)
			for i := 0; i < n; i++ {
				q.Add(fmt.Sprintf("default/obj-%d", rand.IntN(*numKeys)), "generator")
			}
		}
	}()

	<-ctx.Done()
}
