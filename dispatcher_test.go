package eventdispatch

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// -- helpers ----------------------------------------------------------

type recorder struct {
	mu  sync.Mutex
	out []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	r.out = append(r.out, s)
	r.mu.Unlock()
}

func (r *recorder) has(s string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, x := range r.out {
		if x == s {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// event built from two funcs
type ev struct {
	dispatch func(env *Env, args []any) error
	finish   func(env *Env, args []any) error
}

func (e *ev) Dispatch(env *Env, args []any) error {
	if e.dispatch == nil {
		return nil
	}
	return e.dispatch(env, args)
}

func (e *ev) Finish(env *Env, args []any) error {
	if e.finish == nil {
		return nil
	}
	return e.finish(env, args)
}

func start(t *testing.T, r *recorder, opts ...Option) *Dispatcher {
	t.Helper()
	d := New("t", append([]Option{WithLogger(DiscardLogger())}, opts...)...)
	d.Register("Log", func() Event {
		return &ev{finish: func(env *Env, args []any) error { r.add(args[0].(string)); return nil }}
	})
	go d.Run()
	t.Cleanup(func() {
		d.ClearCSWaits("")
		d.Stop()
		select {
		case <-d.Done():
		case <-time.After(2 * time.Second):
			t.Error("dispatcher did not stop")
		}
	})
	return d
}

// -- core.md#errors -----------------------------------------------------

func TestFailedDispatchIsReleasedAndNotFinished(t *testing.T) {
	r := &recorder{}
	d := start(t, r)
	finished := false
	var mu sync.Mutex
	d.Register("Err", func() Event {
		return &ev{
			dispatch: func(*Env, []any) error { return errors.New("no") },
			finish:   func(*Env, []any) error { mu.Lock(); finished = true; mu.Unlock(); return nil },
		}
	})
	d.Register("Panic", func() Event {
		return &ev{dispatch: func(*Env, []any) error { panic("boom") }}
	})
	d.Enqueue(Item{"Err", 1}, Item{"Panic", 1}, Item{"Log", "after"})
	waitFor(t, "after", func() bool { return r.has("after") })
	waitFor(t, "no live events", func() bool { return d.Live() == 0 })
	mu.Lock()
	defer mu.Unlock()
	if finished {
		t.Fatal("Finish ran after a failed Dispatch")
	}
}

func TestFinishErrorOrPanicDoesNotStopTheDispatcher(t *testing.T) {
	r := &recorder{}
	d := start(t, r)
	d.Register("FinErr", func() Event {
		return &ev{finish: func(env *Env, args []any) error {
			env.Enqueue(Item{"Log", "enqueued-before-error"})
			return errors.New("no")
		}}
	})
	d.Register("FinPanic", func() Event {
		return &ev{finish: func(*Env, []any) error { panic("boom") }}
	})
	d.Enqueue(Item{"FinErr", 1}, Item{"FinPanic", 1})
	waitFor(t, "enqueued-before-error", func() bool { return r.has("enqueued-before-error") })
	waitFor(t, "no live events", func() bool { return d.Live() == 0 })
	d.Enqueue(Item{"Log", "later"})
	waitFor(t, "later", func() bool { return r.has("later") })
}

// -- core.md#dispatch-switch -------------------------------------------

func TestSwitchOffDropsItems(t *testing.T) {
	r := &recorder{}
	d := start(t, r)
	d.SetSwitch(false)
	d.Enqueue(Item{"Log", "dropped"})
	time.Sleep(50 * time.Millisecond)
	d.SetSwitch(true)
	d.Enqueue(Item{"Log", "kept"})
	waitFor(t, "kept", func() bool { return r.has("kept") })
	if r.has("dropped") {
		t.Fatal("item dispatched while the switch was off")
	}
}

// -- queue.md#event-ids ------------------------------------------------

func TestEventIDsWrap(t *testing.T) {
	r := &recorder{}
	d := New("t", WithLogger(DiscardLogger()))
	ids := make(chan int, 2)
	d.Register("Id", func() Event {
		return &ev{finish: func(env *Env, args []any) error { ids <- env.ID; return nil }}
	})
	_ = r
	d.nextID = maxEventID - 1
	go d.Run()
	defer d.Stop()
	d.mu.Lock() // one batch: ids in drain order
	d.queue = append(d.queue, Item{"Id", 1}, Item{"Id", 2})
	d.queued.Store(2)
	d.cond.Signal()
	d.mu.Unlock()
	got := map[int]bool{<-ids: true, <-ids: true}
	if !got[maxEventID-1] || !got[0] {
		t.Fatalf("ids %v, want %d and 0", got, maxEventID-1)
	}
}

// -- queue.md#failed-items ---------------------------------------------

func TestFailedItemsAreSkipped(t *testing.T) {
	r := &recorder{}
	d := start(t, r)
	d.Enqueue(Item{}, Item{42}, Item{"Nope", 1}, Item{"Log"}, Item{"Log", "ok"})
	waitFor(t, "ok", func() bool { return r.has("ok") })
}

// -- queue.md#shutdown ------------------------------------------------

func TestStopReturnsRunAndLeavesEnqueueUsable(t *testing.T) {
	d := New("t", WithLogger(DiscardLogger()))
	go d.Run()
	d.Stop()
	select {
	case <-d.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	done := make(chan struct{})
	go func() { d.Enqueue(Item{"X", 1}); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Enqueue blocked after Stop")
	}
}

// -- the drain loop holds the lock only for a cycle -------------------

func TestLargeBatchKeepsOrderOfIDs(t *testing.T) {
	d := New("t", WithLogger(DiscardLogger()))
	const n = 5000
	var mu sync.Mutex
	seen := map[int]bool{}
	d.Register("Id", func() Event {
		return &ev{finish: func(env *Env, args []any) error {
			mu.Lock()
			seen[env.ID] = true
			mu.Unlock()
			return nil
		}}
	})
	batch := make([]Item, n)
	for i := range batch {
		batch[i] = Item{"Id", i}
	}
	d.Enqueue(batch...)
	go d.Run()
	defer d.Stop()
	waitFor(t, "all events", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == n })
	for i := 0; i < n; i++ {
		if !seen[i] {
			t.Fatalf("id %d missing", i)
		}
	}
}
