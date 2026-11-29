package vnet

import "testing"

// TestReroutePreservesOrder enforces requirement 4: messages sent while
// a VM is in migration downtime are buffered and flushed in strict order
// on the same connection, with no loss or duplicate.
func TestReroutePreservesOrder(t *testing.T) {
	s := NewSwitch()
	s.RegisterPeer(900, "peer")
	s.RegisterVM(1, "node-a")

	conn := "conn-1"
	// Normal traffic before migration.
	for i := 0; i < 3; i++ {
		if err := s.Send(1, 900, conn, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	s.BeginMigration(1)
	// Messages during downtime must be buffered, not dropped.
	for i := 3; i < 8; i++ {
		if err := s.Send(1, 900, conn, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(s.Delivered(conn)); got != 3 {
		t.Fatalf("delivered during downtime = %d, want 3 (rest buffered)", got)
	}
	flushed, err := s.Reroute(1, "node-b")
	if err != nil {
		t.Fatal(err)
	}
	if flushed != 5 {
		t.Fatalf("flushed = %d, want 5", flushed)
	}
	// Post-reroute traffic on the same connection id.
	if err := s.Send(1, 900, conn, []byte{8}); err != nil {
		t.Fatal(err)
	}

	log := s.Delivered(conn)
	if len(log) != 9 {
		t.Fatalf("total delivered = %d, want 9", len(log))
	}
	for i, dg := range log {
		if dg.Seq != i+1 || dg.Payload[0] != byte(i) || dg.ConnID != conn {
			t.Fatalf("position %d broken: %+v payload %v", i, dg, dg.Payload[0])
		}
	}
	st := s.SnapshotStats()[conn]
	if st.Dropped != 0 || st.Sent != 9 || st.Delivered != 9 {
		t.Fatalf("stats wrong: %+v", st)
	}
	if s.Location(1) != "node-b" {
		t.Fatalf("location = %s, want node-b", s.Location(1))
	}
}
