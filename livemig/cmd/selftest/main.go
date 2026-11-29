package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"livemig/internal/selftest"
)

func main() {
	cases := flag.Int("cases", 300, "number of migration cases to run")
	pages := flag.Int("pages", 256, "virtual memory size in pages per VM")
	steps := flag.Int64("steps", 4000, "workload steps per VM")
	limitPages := flag.Int("limit-pages", 16, "source extra-memory cap in pages")
	seedBase := flag.Uint64("seed", 42, "base seed (fixed => fully reproducible)")
	flag.Parse()

	opts := selftest.Options{
		Cases:      *cases,
		PageCount:  *pages,
		Steps:      *steps,
		ExtraLimit: int64(*limitPages) * 4096,
		Bandwidth:  125_000_000,
		Latency:    time.Millisecond,
		SeedBase:   *seedBase,
		Progress: func(done, total int, r selftest.CaseResult) {
			if done%25 == 0 || done == total {
				fmt.Printf("  ...%d/%d (latest profile=%s crash=%s/%s ok=%v)\n",
					done, total, r.Profile, r.CrashSide, r.CrashPhase, r.OK)
			}
		},
	}

	fmt.Printf("Running %d deterministic live-migration cases (seed=%d)...\n", *cases, *seedBase)
	start := time.Now()
	sum, err := selftest.Run(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "self-test error: %v\n", err)
		os.Exit(1)
	}
	elapsed := time.Since(start)

	fmt.Println()
	fmt.Println("================ SELF-TEST REPORT ================")
	fmt.Printf("cases: %d   passed: %d   failed: %d   wall: %s\n",
		sum.Cases, sum.Passed, sum.Failed, elapsed.Round(time.Millisecond))
	fmt.Printf("source-daemon crash cases: %d (VM survived in %d)\n",
		sum.SourceCrashes, sum.SourceSurvived)
	fmt.Printf("source extra-memory always within cap: %v\n", sum.WithinMemCap)
	fmt.Printf("source VM memory fully released:       %v\n", sum.SourceFreed)
	fmt.Printf("max observed downtime:                 %d ms\n", sum.MaxDowntimeMS)
	fmt.Printf("total bytes (pre-copy):  %d\n", sum.TotalBytes)
	fmt.Printf("total bytes (cold copy): %d  (%.1fx more)\n",
		sum.TotalColdBytes, ratio(sum.TotalColdBytes, sum.TotalBytes))
	fmt.Println()
	fmt.Printf("%-8s %5s %14s %14s %10s %10s\n",
		"profile", "cases", "avgDown(ms)", "avgBytes", "avgRounds", "maxDown(ms)")
	for _, name := range []string{"cold", "light", "medium", "hot", "frenzy"} {
		a := sum.ByProfile[name]
		if a == nil {
			continue
		}
		fmt.Printf("%-8s %5d %14.2f %14.0f %10.1f %10d\n",
			name, a.Cases, a.AvgDownMS, a.AvgBytes, a.AvgRounds, a.MaxDownMS)
	}

	if len(sum.Failures) > 0 {
		fmt.Println()
		fmt.Printf("FAILURES (%d), first up to 10:\n", len(sum.Failures))
		for i, f := range sum.Failures {
			if i >= 10 {
				break
			}
			fmt.Printf("  case %d seed=%d profile=%s crash=%s/%s: %s\n",
				f.Index, f.Seed, f.Profile, f.CrashSide, f.CrashPhase, f.Error)
		}
		os.Exit(1)
	}
	fmt.Println()
	fmt.Println("ALL CASES PASSED")
}

func ratio(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}
