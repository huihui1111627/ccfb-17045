package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"livemig/internal/vm"
	"livemig/internal/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	webDir := flag.String("web", "web", "directory containing index.html and app.js")
	flag.Parse()

	// Demo cluster: three nodes. The extra-memory cap is deliberately
	// small (16 pages) so the bounded-buffer behavior is visible.
	orch := web.NewOrchestrator(web.Config{
		NodeNames:     []string{"node-a", "node-b", "node-c"},
		ExtraMemLimit: int64(16) * vm.PageSize,
		Bandwidth:     4 * 1024 * 1024, // 4 MB/s slow link: rounds take visible time
		Latency:       2 * time.Millisecond,
	})
	orch.RegisterPeer(900, "peer-node")

	// A small fleet spanning the dirty-rate spectrum. Each VM gets a
	// visible tick delay so the human eye can follow pre-copy rounds.
	specs := []struct {
		id         int
		name, node string
		prob       float64
		hot, burst int
	}{
		{1, "fossil-cold", "node-a", 0.03, 8, 64},
		{2, "fossil-light", "node-a", 0.15, 16, 128},
		{3, "fossil-hot", "node-b", 0.7, 48, 512},
		{4, "fossil-frenzy", "node-c", 1.0, 64, vm.PageSize},
	}
	for _, s := range specs {
		spec := vm.WorkloadSpec{
			Seed:      uint64(1000 + s.id),
			Steps:     200000,
			PageCount: 512,
			HotPages:  s.hot,
			DirtyProb: s.prob,
			MaxBurst:  s.burst,
			FileEvery: 500,
			PeerEvery: 300,
			FileName:  fmt.Sprintf("%s.chk", s.name),
			PeerID:    900,
			ConnID:    fmt.Sprintf("conn-vm%d", s.id),
		}
		if _, err := orch.CreateVM(s.id, s.name, s.node, spec, 2*time.Millisecond); err != nil {
			log.Fatalf("create vm %d: %v", s.id, err)
		}
	}

	srv := web.NewServer(orch, *webDir)
	fmt.Printf("live-migration demo on http://localhost%s\n", *addr)
	fmt.Println("VMs: fossil-cold, fossil-light (node-a), fossil-hot (node-b), fossil-frenzy (node-c)")
	log.Fatal(http.ListenAndServe(*addr, srv.Handler()))
}
