package eventdispatch

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// -- cs.md#rounds: the cut point, under load --------------------------

func TestRoundCompletesWhileRightsAcquire(t *testing.T) {
	for trial := 0; trial < 200; trial++ {
		cs := NewCompositeSemaphore([]string{"a"})
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 40; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				if _, err := cs.Acquire(fmt.Sprint("r", i), nil); err != nil {
					t.Error(err)
				}
			}(i)
		}
		close(start)
		for i := 0; i < 200; i++ {
			cs.Release("a", nil)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		for waiting := true; waiting; {
			select {
			case <-done:
				waiting = false
			case <-time.After(time.Millisecond):
				cs.Release("a", nil) // rights that acquired after the last round
			}
		}
	}
}

func TestReleasedRightMayAcquireAgain(t *testing.T) {
	cs := NewCompositeSemaphore([]string{"a"})
	for _, status := range []string{"first", "second"} {
		registered := make(chan struct{})
		got := make(chan any, 1)
		go func() {
			st, err := cs.Acquire("r1", func() { close(registered) })
			if err != nil {
				t.Error(err)
			}
			got <- st
		}()
		<-registered
		cs.Release("a", status)
		if st := <-got; st != status {
			t.Fatalf("status %v, want %v", st, status)
		}
	}
}

func TestDuplicateWaitingRightFails(t *testing.T) {
	cs := NewCompositeSemaphore([]string{"a"})
	registered := make(chan struct{})
	go func() { _, _ = cs.Acquire("r1", func() { close(registered) }) }()
	<-registered
	if _, err := cs.Acquire("r1", nil); err == nil {
		t.Fatal("second acquire of a waiting right succeeded")
	}
	cs.Release("a", nil)
}

func TestAddLeftWaitsForTheRoundToEnd(t *testing.T) {
	cs := NewCompositeSemaphore([]string{"a", "b"})
	registered := make(chan struct{})
	go func() { _, _ = cs.Acquire("r1", func() { close(registered) }) }()
	<-registered
	cs.Release("a", nil) // a round is in progress
	added := make(chan struct{})
	go func() { cs.AddLeft("c"); close(added) }()
	select {
	case <-added:
		t.Fatal("AddLeft changed the lefts mid-round")
	case <-time.After(50 * time.Millisecond):
	}
	cs.Release("b", nil) // round ends
	select {
	case <-added:
	case <-time.After(time.Second):
		t.Fatal("AddLeft did not proceed after the round")
	}
}

// -- the CS gate and registration, with forced timing ------------------

// withHook sets the handoff hook for one test.
func withHook(t *testing.T, fn func(site string)) {
	t.Helper()
	SetHandoffHook(fn)
	t.Cleanup(func() { SetHandoffHook(nil) })
}

func TestGateOpensOnlyOnceTheWaitIsWaiting(t *testing.T) {
	// a slow acquire: a gate that opened on registry insertion would let
	// the CSRelease in the same batch complete the round first
	withHook(t, func(site string) {
		if site == "semaphore.acquire" {
			time.Sleep(100 * time.Millisecond)
		}
	})
	r := &recorder{}
	d := start(t, r, WithCS())
	d.Enqueue(Item{"CSWait", "a", "r1", "Log", "x"}, Item{"CSRelease", "a", 0, 0})
	waitFor(t, "x", func() bool { return r.has("x") })
}

func TestLateJoinerStaysReachable(t *testing.T) {
	// hold the first CSWait in cleanup, after its round fired, while a
	// second CSWait joins the same semaphore
	hold := make(chan struct{})
	var first atomic.Bool
	withHook(t, func(site string) {
		if site == "cswait.cleanup" && first.CompareAndSwap(false, true) {
			<-hold
		}
	})
	r := &recorder{}
	d := start(t, r, WithCS())
	d.Enqueue(Item{"CSWait", "a", "r1", "Log", "x"})
	waitFor(t, "r1 waiting", func() bool { cs, ok := d.Semaphore("a"); return ok && cs.Waiting("r1") })
	d.Enqueue(Item{"CSRelease", "a", 0, 0}) // round 1: r1 released, held in cleanup
	time.Sleep(50 * time.Millisecond)
	d.Enqueue(Item{"CSWait", "a", "r2", "Log", "y"}) // joins
	waitFor(t, "r2 waiting", func() bool { cs, ok := d.Semaphore("a"); return ok && cs.Waiting("r2") })
	close(hold) // r1 cleans up
	waitFor(t, "x", func() bool { return r.has("x") })
	d.Enqueue(Item{"CSRelease", "a", 0, 0}) // round 2 must reach r2
	waitFor(t, "y", func() bool { return r.has("y") })
}

func TestGateDoesNotMissAWaitThatFinishedFast(t *testing.T) {
	// the gate looks late: by then the CSWait has registered, been
	// released by an outside actor, and cleaned up
	withHook(t, func(site string) {
		if site == "gate.wait" {
			time.Sleep(300 * time.Millisecond)
		}
	})
	r := &recorder{}
	d := start(t, r, WithCS())
	go func() { // outside actor: release as soon as r1 waits
		for i := 0; i < 1000; i++ {
			if cs, ok := d.Semaphore("a"); ok && cs.Waiting("r1") {
				cs.Release("a", 1)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	d.Enqueue(Item{"CSWait", "a", "r1", "Log", "x"}, Item{"Log", "z"})
	waitFor(t, "x and z", func() bool { return r.has("x") && r.has("z") })
}

func TestOverlapInBatchRejectsTheLaterWait(t *testing.T) {
	r := &recorder{}
	d := start(t, r, WithCS())
	d.Enqueue(Item{"CSWait", "a,b", "r1", "Log", "x"}, Item{"CSWait", "b,c", "r2", "Log", "y"})
	waitFor(t, "r1 waiting", func() bool { cs, ok := d.Semaphore("a"); return ok && cs.Waiting("r1") })
	time.Sleep(50 * time.Millisecond) // r2, if wrongly accepted, registers too
	// the rejected wait registers nothing, whatever the goroutine order
	if _, ok := d.Semaphore("c"); ok {
		t.Fatal("the overlapping CSWait registered left c")
	}
	if a, _ := d.Semaphore("a"); func() bool { b, _ := d.Semaphore("b"); return a != b }() {
		t.Fatal("left b does not belong to the first CSWait's semaphore")
	}
	d.Enqueue(Item{"CSRelease", "a,b", 0, 0}, Item{"CSRelease", "c", 0, 0})
	waitFor(t, "x", func() bool { return r.has("x") })
	time.Sleep(50 * time.Millisecond)
	if r.has("y") {
		t.Fatal("overlapping CSWait was accepted")
	}
}

func TestClearReleasesWithoutPending(t *testing.T) {
	r := &recorder{}
	d := start(t, r, WithCS())
	d.Enqueue(Item{"CSWait", "a", "r1", "Log", "x"})
	waitFor(t, "r1 waiting", func() bool { cs, ok := d.Semaphore("a"); return ok && cs.Waiting("r1") })
	d.ClearCSWaits("")
	waitFor(t, "cleanup", func() bool { _, ok := d.Semaphore("a"); return !ok })
	if r.has("x") {
		t.Fatal("a cleared CSWait enqueued its pending item")
	}
}

func TestParseLefts(t *testing.T) {
	ls, id := ParseLefts("b,a,b")
	if fmt.Sprint(ls) != "[a b]" || id != "a,b" {
		t.Fatalf("got %v %q", ls, id)
	}
}
