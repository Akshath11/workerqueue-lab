// workqueue-lab
// =============
//
// Makes client-go's workqueue.RateLimitingInterface mechanics observable
// under real load: deduplication, the dirty/processing set pair (the
// internal locking that makes concurrent workers safe), and exponential
// backoff rate limiting.
//
// Two modes:
//
//	--mode=direct    pure queue mechanics. A generator floods the queue
//	                 with a tiny set of keys; workers process them.
//	--mode=pipeline  the realistic path: k6/curl -> HTTP /trigger ->
//	                 real kube-apiserver write (envtest) -> Cacher fan-out
//	                 -> SharedInformer -> queue.Add -> workers.
//
// File map:  queue.go = the observable queue + workers (start there)
//            mode_direct.go = the load generator
//            mode_pipeline.go = envtest + informer + HTTP endpoint
//            this file = flags, wiring, stats printer
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"
)

var (
	mode      = flag.String("mode", "direct", "direct (pure workqueue mechanics) | pipeline (envtest apiserver + informer + HTTP trigger)")
	rate      = flag.Int("rate", 50000, "[direct] enqueues per second")
	numKeys   = flag.Int("keys", 20, "[direct] key cardinality | [pipeline] ConfigMap pool size (obj-0 .. obj-N-1)")
	workers   = flag.Int("workers", 5, "worker goroutines pulling from the queue")
	workMS    = flag.Int("work-ms", 5, "simulated reconcile time per item, milliseconds")
	failRate  = flag.Float64("fail-rate", 0.10, "probability (0..1) that a worker fails an item and AddRateLimiteds it")
	port      = flag.Int("port", 8080, "[pipeline] HTTP listen port for POST /trigger/{name}")
	logSample = flag.Int("log-sample", 1000, "log 1 in N high-volume events; key default/obj-0 is logged in full; --log-sample=1 logs everything")
)

func main() {
	log.SetFlags(log.Lmicroseconds) // sub-ms timestamps: backoff and redelivery gaps become visible
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st := newStats()
	q := newObservableQueue(st)

	for i := 0; i < *workers; i++ {
		w := &worker{id: i, q: q, st: st}
		go w.run()
	}

	// Each runner blocks until Ctrl-C and cleans up its own world.
	switch *mode {
	case "direct":
		runDirect(ctx, q, st)
	case "pipeline":
		runPipeline(ctx, q, st)
	default:
		log.Fatalf("[SETUP] unknown --mode %q (want: direct | pipeline)", *mode)
	}

	log.Printf("[SETUP] Ctrl-C received — shutting the queue down (workers finish in-flight items, then exit)")
	q.ShutDown()
	time.Sleep(200 * time.Millisecond) // let final log lines flush
}

// failedRoll is the worker's dice: true with probability --fail-rate.
func failedRoll() bool { return rand.Float64() < *failRate }

// --- [STATS] printer ---------------------------------------------------------

func runStatsPrinter(ctx context.Context, q *observableQueue, st *stats, withLatency bool) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		enq, adds, ded, rwp := st.enqueued.Load(), st.adds.Load(), st.dedup.Load(), st.rwp.Load()
		proc, fail := st.processed.Load(), st.failures.Load()
		absorbed := ded + rwp
		pct := 0.0
		if adds > 0 {
			pct = 100 * float64(absorbed) / float64(adds)
		}
		line := fmt.Sprintf("[STATS] queue.Len=%d enqueued=%s adds-total=%s dedup-noop=%s rwp-marked=%s processed=%s rate-limited=%s | adds-absorbed=%.1f%% | top-retries: %s",
			q.Len(), comma(enq), comma(adds), comma(ded), comma(rwp), comma(proc), comma(fail), pct, topRetried(st, 5))
		if withLatency {
			line += " | " + latencySummary(st)
		}
		log.Print(line)
	}
}

func topRetried(st *stats, n int) string {
	st.mu.Lock()
	defer st.mu.Unlock()
	type kv struct {
		k string
		v int64
	}
	var list []kv
	for k, v := range st.perKeyFailures {
		list = append(list, kv{k, v})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].v > list[j].v })
	if len(list) == 0 {
		return "(none yet)"
	}
	var parts []string
	for i := 0; i < n && i < len(list); i++ {
		parts = append(parts, fmt.Sprintf("%s=%d", list[i].k, list[i].v))
	}
	return strings.Join(parts, " ")
}

func latencySummary(st *stats) string {
	st.latMu.Lock()
	n := st.latIdx
	if st.latFull {
		n = len(st.lat)
	}
	cp := make([]time.Duration, n)
	copy(cp, st.lat[:n])
	st.latMu.Unlock()
	if n == 0 {
		return "/trigger: no requests yet"
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	pct := func(p float64) time.Duration {
		return cp[int(p*float64(n-1))].Round(time.Microsecond)
	}
	return fmt.Sprintf("/trigger reqs=%s p50=%s p95=%s p99=%s (window=%d)",
		comma(st.triggers.Load()), pct(0.50), pct(0.95), pct(0.99), n)
}

// comma renders 1234567 as "1,234,567" so big counters stay readable.
func comma(n int64) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	pre := len(s) % 3
	if pre > 0 {
		b.WriteString(s[:pre])
	}
	for i := pre; i < len(s); i += 3 {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}
