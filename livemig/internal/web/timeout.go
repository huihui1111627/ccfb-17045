package web

import "time"

// timeoutAfter is a tiny wrapper kept separate so tests can stub it if
// needed; it just wraps time.After.
func timeoutAfter(secs int) <-chan time.Time {
	return time.After(time.Duration(secs) * time.Second)
}
