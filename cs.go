package eventdispatch

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// ClearedStatus is the status a cleared CS wait is released with; its
// CSWait enqueues nothing (spec cs.md#clear).
const ClearedStatus = -1

// csState is a dispatcher's CS registry (spec cs.md#blackboard-keys).
// One lock guards it all; cond is signalled when a CSWait registers.
type csState struct {
	mu       sync.Mutex
	cond     *sync.Cond
	registry map[string]*CompositeSemaphore // left -> semaphore
	ids      map[string]bool                // identifiers of live CSWaits
	pending  map[string]int                 // dispatched CSWaits not yet waiting
}

func newCSState() *csState {
	s := &csState{
		registry: map[string]*CompositeSemaphore{},
		ids:      map[string]bool{},
		pending:  map[string]int{},
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// registered counts one CSWait on identifier as waiting (or as never
// going to), and wakes the gate.
func (s *csState) registered(identifier string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending[identifier] > 0 {
		s.pending[identifier]--
		if s.pending[identifier] == 0 {
			delete(s.pending, identifier)
		}
	}
	s.cond.Broadcast()
}

// ParseLefts normalizes a lefts string: split on ",", deduplicated,
// sorted. The identifier is the normalized lefts joined with ","
// (spec cs.md#lefts).
func ParseLefts(s string) (lefts []string, identifier string) {
	seen := map[string]bool{}
	for _, l := range strings.Split(s, ",") {
		if !seen[l] {
			seen[l] = true
			lefts = append(lefts, l)
		}
	}
	sort.Strings(lefts)
	return lefts, strings.Join(lefts, ",")
}

// csGate is the pre-drain hook of a CS dispatcher (spec
// queue.md#cs-gate). Called with d.mu held.
func (d *Dispatcher) csGate() {
	s := d.cs
	handoff("gate")
	var accepted []Item
	var expected []string
	var rest []Item
	claimed := map[string]bool{}  // lefts of CSWaits accepted in this batch
	batchIDs := map[string]bool{} // their identifiers

	s.mu.Lock()
	for _, item := range d.queue {
		if len(item) == 0 || item[0] != "CSWait" {
			rest = append(rest, item)
			continue
		}
		lefts, ok := item1String(item)
		if !ok {
			d.log.Warn("eventdispatch: malformed CSWait", "item", fmt.Sprint(item))
			continue
		}
		ls, identifier := ParseLefts(lefts)
		switch {
		case s.ids[identifier] || batchIDs[identifier]:
			// exactly the same lefts: joins
		case overlaps(ls, s.registry, claimed):
			d.log.Warn("eventdispatch: CSWait overlaps a live CSWait, rejected",
				"lefts", identifier)
			continue
		default:
			for _, l := range ls {
				claimed[l] = true
			}
			batchIDs[identifier] = true
		}
		accepted = append(accepted, item)
		expected = append(expected, identifier)
	}
	s.mu.Unlock()

	d.queue = rest
	d.queued.Store(int64(len(rest)))

	for i, item := range accepted {
		s.mu.Lock()
		s.pending[expected[i]]++
		s.mu.Unlock()
		if err := d.dispatchItem(item); err != nil {
			d.log.Warn("eventdispatch: CSWait failed", "item", fmt.Sprint(item), "err", err)
			s.registered(expected[i]) // never started: never waits
		}
	}

	// wait until every CSWait this batch dispatched is waiting on its
	// semaphore (or has failed): only then may a CSRelease run
	handoff("gate.wait")
	s.mu.Lock()
	for anyPending(s.pending, expected) {
		s.cond.Wait()
	}
	s.mu.Unlock()
	handoff("gate.open")
}

func item1String(item Item) (string, bool) {
	if len(item) < 2 {
		return "", false
	}
	s, ok := item[1].(string)
	return s, ok
}

func overlaps(ls []string, registry map[string]*CompositeSemaphore, claimed map[string]bool) bool {
	for _, l := range ls {
		if registry[l] != nil || claimed[l] {
			return true
		}
	}
	return false
}

func anyPending(pending map[string]int, ids []string) bool {
	for _, id := range ids {
		if pending[id] > 0 {
			return true
		}
	}
	return false
}

// ClearCSWaits releases the waiting CSWaits with ClearedStatus: all of
// them, or, if key is not empty, those on the semaphore of left key.
func (d *Dispatcher) ClearCSWaits(key string) {
	s := d.cs
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	done := map[*CompositeSemaphore]bool{}
	for l, cs := range s.registry {
		if (key != "" && l != key) || done[cs] {
			continue
		}
		done[cs] = true
		cs.releaseAll(ClearedStatus)
	}
}

// Semaphore returns the composite semaphore registered for left, if any.
func (d *Dispatcher) Semaphore(left string) (*CompositeSemaphore, bool) {
	if d.cs == nil {
		return nil, false
	}
	d.cs.mu.Lock()
	defer d.cs.mu.Unlock()
	cs, ok := d.cs.registry[left]
	return cs, ok
}

// CSWait holds a pending item until every one of its lefts has been
// released (spec cs.md#cswait).
//
// Item: ["CSWait", lefts, requester, <pending item...>].
type CSWait struct {
	lefts      []string
	identifier string
	cs         *CompositeSemaphore
	status     any
	using      bool
	cleaned    bool
	signalOnce sync.Once
	state      *csState
}

var errNoCS = errors.New("eventdispatch: dispatcher has no CS (use WithCS)")

// Dispatch registers (or joins) the semaphore for its lefts and blocks
// until a round releases it.
func (w *CSWait) Dispatch(env *Env, args []any) (err error) {
	s := env.Dispatcher.cs
	if s == nil {
		return errNoCS
	}
	w.state = s
	defer w.signal() // however Dispatch ends, the gate must not wait for it
	if len(args) < 2 {
		return errors.New("CSWait: want lefts, requester, pending item")
	}
	lefts, ok := args[0].(string)
	if !ok {
		return fmt.Errorf("CSWait: lefts %v is not a string", args[0])
	}
	w.lefts, w.identifier = ParseLefts(lefts)
	requester := fmt.Sprint(args[1])

	s.mu.Lock()
	if s.ids[w.identifier] {
		w.cs = s.registry[w.lefts[0]]
	} else {
		w.cs = NewCompositeSemaphore(w.lefts)
		s.ids[w.identifier] = true
		for _, l := range w.lefts {
			s.registry[l] = w.cs
		}
	}
	// created or joined: hold a share until cleanup, so the registration
	// outlives this CSWait only while another one still uses it
	w.cs.users++
	w.using = true
	s.mu.Unlock()

	status, err := w.cs.Acquire(requester, w.signal)
	if err != nil {
		w.cleanup()
		return err
	}
	w.status = status
	return nil
}

func (w *CSWait) signal() {
	w.signalOnce.Do(func() {
		if w.state != nil {
			w.state.registered(w.identifier)
		}
	})
}

// cleanup gives back this CSWait's share (once). The last CSWait using a
// semaphore removes its registration.
func (w *CSWait) cleanup() {
	if w.cleaned || !w.using {
		return
	}
	w.cleaned = true
	handoff("cswait.cleanup")
	s := w.state
	s.mu.Lock()
	defer s.mu.Unlock()
	w.cs.users--
	if w.cs.users > 0 {
		return
	}
	owned := s.registry[w.lefts[0]] == w.cs
	for _, l := range w.lefts {
		if s.registry[l] == w.cs {
			delete(s.registry, l)
		}
	}
	if owned {
		delete(s.ids, w.identifier)
	}
}

// Finish cleans up, then enqueues the pending item unless the wait was
// cleared.
func (w *CSWait) Finish(env *Env, args []any) error {
	w.cleanup()
	if st, ok := w.status.(int); ok && st == ClearedStatus {
		return nil
	}
	pending := append(Item(nil), args[2:]...)
	env.Enqueue(pending)
	return nil
}

// CSRelease releases lefts (spec cs.md#csrelease).
//
// Item: ["CSRelease", lefts, <unused>, status], with an integer status.
type CSRelease struct{}

// Dispatch releases each left that has a registered semaphore. A
// release for a left with no registered CSWait is lost.
func (CSRelease) Dispatch(env *Env, args []any) error {
	s := env.Dispatcher.cs
	if s == nil {
		return errNoCS
	}
	if len(args) != 3 {
		return fmt.Errorf("CSRelease: want 3 arguments, got %d", len(args))
	}
	lefts, ok := args[0].(string)
	if !ok {
		return fmt.Errorf("CSRelease: lefts %v is not a string", args[0])
	}
	status, err := asInt(args[2])
	if err != nil {
		return fmt.Errorf("CSRelease: status: %w", err)
	}
	ls, _ := ParseLefts(lefts)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range ls {
		if cs := s.registry[l]; cs != nil {
			cs.Release(l, status)
		}
	}
	return nil
}

// Finish does nothing: CSRelease is a signal, not a process.
func (CSRelease) Finish(*Env, []any) error { return nil }

func asInt(v any) (int, error) {
	switch n := v.(type) {
	case int:
		return n, nil
	case int64:
		return int(n), nil
	case float64:
		if n != float64(int(n)) {
			return 0, fmt.Errorf("%v is not an integer", n)
		}
		return int(n), nil
	}
	return 0, fmt.Errorf("%v is not a number", v)
}
