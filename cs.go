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

// VolatileKey is the blackboard key of the CS state (the reference's `volatile`).
const VolatileKey = "volatile"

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

// CSState is the CS registry, kept on the blackboard under `volatile`
// and shared by every CS dispatch on that blackboard (the reference's
// cs_registry, cs_set, cs_pending and cs_cv). One mutex guards it.
type CSState struct {
	mu         sync.Mutex
	csRegistry map[string]*CompositeSemaphore // left -> semaphore
	csSet      map[string]bool                // identifiers of live CSWaits
	csPending  map[string]int                 // dispatched CSWaits not yet waiting
	users      map[*CompositeSemaphore]int

	// CsCv is notified whenever a CSWait registers.
	CsCv *Condition
}

func newCSState() *CSState {
	return &CSState{
		csRegistry: map[string]*CompositeSemaphore{},
		csSet:      map[string]bool{},
		csPending:  map[string]int{},
		users:      map[*CompositeSemaphore]int{},
		CsCv:       NewCondition(),
	}
}

// Volatile returns the CS state on bb, creating it if absent.
func Volatile(bb *Blackboard) *CSState {
	return bb.GetOrSet(VolatileKey, func() any { return newCSState() }).(*CSState)
}

// Registered counts one CSWait on identifier as waiting (or as never
// going to), and wakes waiters.
func (s *CSState) Registered(identifier string) {
	s.mu.Lock()
	if n := s.csPending[identifier]; n <= 1 {
		delete(s.csPending, identifier)
	} else {
		s.csPending[identifier] = n - 1
	}
	s.mu.Unlock()
	s.CsCv.NotifyAll()
}

// Outstanding reports whether any of ids has a CSWait not yet waiting.
func (s *CSState) Outstanding(ids []string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		if s.csPending[id] > 0 {
			return true
		}
	}
	return false
}

// Semaphore returns the composite semaphore registered for left.
func (s *CSState) Semaphore(left string) (*CompositeSemaphore, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cs, ok := s.csRegistry[left]
	return cs, ok
}

// CSBQCVED is the CS level (spec trunk.md#csbqcved): the reference's
// CSBQCVED(blackboard, name). Its PriorCb is the CS gate. It registers
// CSWait and CSRelease on the blackboard if they are absent.
type CSBQCVED struct {
	BlackboardQueueCVED
}

// NewCSBQCVED is the reference's CSBQCVED(blackboard, name).
func NewCSBQCVED(bb *Blackboard, name string) *CSBQCVED {
	d := &CSBQCVED{}
	d.initCS(bb, name)
	d.Bind(d)
	return d
}

func (d *CSBQCVED) initCS(bb *Blackboard, name string) {
	d.initQueue(bb, name)
	d.RegisterBlackboardAssets(bb, name)
}

// RegisterBlackboardAssets adds the CS state and the CS event types.
func (d *CSBQCVED) RegisterBlackboardAssets(bb *Blackboard, name string) {
	d.BlackboardQueueCVED.RegisterBlackboardAssets(bb, name)
	Volatile(bb)
	bb.GetOrSet("CSWait", func() any { return CSWaitType })
	bb.GetOrSet("CSRelease", func() any { return CSReleaseType })
}

// DispatchCSWaits is the CS partition (the reference's
// _dispatch_cs_waits): it takes this cycle's CSWaits out of the queue,
// rejects overlapping ones, and dispatches the rest on the threaded
// vehicle (QueueDoDispatch, never an override). It returns the accepted
// identifiers.
func (d *CSBQCVED) DispatchCSWaits(bb *Blackboard) []string {
	s := Volatile(bb)
	waits := bb.MustGet(d.QueueName).(*BlackboardQueue).TakeIf(func(it Item) bool {
		return len(it) > 0 && it[0] == "CSWait"
	})
	type accept struct {
		item Item
		id   string
	}
	var accepted []accept
	claimed := map[string]bool{}  // lefts of CSWaits accepted in this batch
	batchIDs := map[string]bool{} // their identifiers
	s.mu.Lock()
	for _, it := range waits {
		raw, ok := "", len(it) > 1
		if ok {
			raw, ok = it[1].(string)
		}
		if !ok {
			d.InternalLog("malformed CSWait", "item", fmt.Sprint(it))
			continue
		}
		lefts, id := ParseLefts(raw)
		switch {
		case s.csSet[id] || batchIDs[id]: // exactly the same lefts: joins
		case overlaps(lefts, s.csRegistry, claimed):
			d.InternalLog("left overlap caught, rejecting CSWait", "identifier", id)
			continue
		default:
			for _, l := range lefts {
				claimed[l] = true
			}
			batchIDs[id] = true
		}
		accepted = append(accepted, accept{it, id})
	}
	for _, a := range accepted {
		s.csPending[a.id]++
	}
	s.mu.Unlock()
	ids := make([]string, 0, len(accepted))
	for _, a := range accepted {
		if err := d.QueueDoDispatch(bb, a.item); err != nil {
			d.Log.Warn("eventdispatch: failed dispatch", "dispatch", d.EdID, "item", fmt.Sprint(a.item), "err", err)
			s.Registered(a.id) // never started: never registers
		}
		ids = append(ids, a.id)
	}
	return ids
}

func overlaps(ls []string, registry map[string]*CompositeSemaphore, claimed map[string]bool) bool {
	for _, l := range ls {
		if registry[l] != nil || claimed[l] {
			return true
		}
	}
	return false
}

// PriorCb is the CS gate: this cycle's CSWaits dispatch first, and the
// rest of the queue waits until every accepted one is waiting on its
// semaphore.
func (d *CSBQCVED) PriorCb(bb *Blackboard) bool {
	handoff("gate")
	ids := d.DispatchCSWaits(bb)
	handoff("gate.wait")
	s := Volatile(bb)
	for {
		seen := s.CsCv.Generation()
		if !s.Outstanding(ids) {
			break
		}
		s.CsCv.Wait(seen)
	}
	handoff("gate.open")
	return true
}

// ClearCSWaits releases waiting CSWaits with ClearedStatus: all (key
// "") or those on left key's semaphore.
func (d *CSBQCVED) ClearCSWaits(bb *Blackboard, key string) {
	s := Volatile(bb)
	s.mu.Lock()
	sems := map[*CompositeSemaphore]bool{}
	for left, sem := range s.csRegistry {
		if key == "" || left == key {
			sems[sem] = true
		}
	}
	s.mu.Unlock()
	for sem := range sems {
		sem.releaseAll(ClearedStatus)
	}
}

// Semaphore returns the composite semaphore registered for left.
func (d *CSBQCVED) Semaphore(left string) (*CompositeSemaphore, bool) {
	return Volatile(d.BB).Semaphore(left)
}

var errNoCS = errors.New("eventdispatch: this dispatch has no CS (a CSBQCVED level)")

func csOf(ed Dispatcher) (*CSState, error) {
	bb := ed.Core().BB
	if bb == nil {
		return nil, errNoCS
	}
	s, ok := bb.MustGet(VolatileKey).(*CSState)
	if !ok {
		return nil, errNoCS
	}
	return s, nil
}

// CSWait holds a pending item until every one of its lefts has been
// released (spec cs.md#cswait).
//
// Item: ["CSWait", lefts, requester, <pending item...>].
type CSWait struct {
	CommonEvent

	lefts      []string
	identifier string
	cs         *CompositeSemaphore
	status     any
	cleaned    bool
	signalOnce sync.Once
	state      *CSState
}

// CSWaitType is CSWait's type, as the blackboard keeps it.
var CSWaitType = NewEventType(func(id int, bb *Blackboard) Event {
	return &CSWait{CommonEvent: NewCommonEvent(id, bb)}
})

// Dispatch registers (or joins) the semaphore for its lefts and blocks
// until a round releases it.
func (w *CSWait) Dispatch(ed Dispatcher, args []any) (_ any, err error) {
	s, err := csOf(ed)
	if err != nil {
		return nil, err
	}
	w.state = s
	defer w.signal(ed) // however Dispatch ends, the gate must not wait for it
	if len(args) < 2 {
		return nil, errors.New("CSWait: want lefts, requester, pending item")
	}
	lefts, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("CSWait: lefts %v is not a string", args[0])
	}
	w.lefts, w.identifier = ParseLefts(lefts)
	requester := fmt.Sprint(args[1])

	// join or create, in one step; hold a share until cleanup
	s.mu.Lock()
	if s.csSet[w.identifier] {
		w.cs = s.csRegistry[w.lefts[0]]
	}
	if w.cs == nil {
		w.cs = NewCompositeSemaphore(w.lefts)
		s.csSet[w.identifier] = true
		for _, l := range w.lefts {
			s.csRegistry[l] = w.cs
		}
	}
	s.users[w.cs]++
	s.mu.Unlock()

	status, err := w.cs.Acquire(requester, func() { w.signal(ed) })
	if err != nil {
		w.cleanup()
		return nil, err
	}
	w.status = status
	return nil, nil
}

func (w *CSWait) signal(ed Dispatcher) {
	w.signalOnce.Do(func() {
		if w.state != nil {
			w.state.Registered(w.identifier)
		}
		if q, ok := ed.(QueueHooks); ok {
			q.QueueLevel().Notify()
		}
	})
}

// cleanup gives back this CSWait's share (once); the last user removes
// the registration.
func (w *CSWait) cleanup() {
	if w.cleaned || w.cs == nil {
		return
	}
	w.cleaned = true
	handoff("cswait.cleanup")
	s := w.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.users[w.cs]--; s.users[w.cs] > 0 {
		return // a later CSWait still uses it
	}
	delete(s.users, w.cs)
	owned := s.csRegistry[w.lefts[0]] == w.cs
	for _, l := range w.lefts {
		if s.csRegistry[l] == w.cs {
			delete(s.csRegistry, l)
		}
	}
	if owned {
		delete(s.csSet, w.identifier)
	}
}

// Finish cleans up, then enqueues the pending item unless the wait was cleared.
func (w *CSWait) Finish(ed Dispatcher, args []any) error {
	w.cleanup()
	if st, ok := w.status.(int); ok && st == ClearedStatus {
		return nil
	}
	q, ok := ed.(QueueHooks)
	if !ok {
		return errNoCS
	}
	q.QueueLevel().Enqueue(append(Item(nil), args[2:]...))
	return nil
}

// CSRelease releases lefts (spec cs.md#csrelease).
//
// Item: ["CSRelease", lefts, <unused>, status], with an integer status.
type CSRelease struct {
	CommonEvent
}

// CSReleaseType is CSRelease's type, as the blackboard keeps it.
var CSReleaseType = NewEventType(func(id int, bb *Blackboard) Event {
	return &CSRelease{CommonEvent: NewCommonEvent(id, bb)}
})

// Dispatch releases each left that has a registered semaphore. A
// release for a left with no registered CSWait is lost.
func (*CSRelease) Dispatch(ed Dispatcher, args []any) (any, error) {
	s, err := csOf(ed)
	if err != nil {
		return nil, err
	}
	if len(args) != 3 {
		return nil, fmt.Errorf("CSRelease: want 3 arguments, got %d", len(args))
	}
	lefts, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("CSRelease: lefts %v is not a string", args[0])
	}
	status, err := asInt(args[2])
	if err != nil {
		return nil, fmt.Errorf("CSRelease: status: %w", err)
	}
	ls, _ := ParseLefts(lefts)
	s.mu.Lock()
	sems := make([]*CompositeSemaphore, len(ls))
	for i, l := range ls {
		sems[i] = s.csRegistry[l]
	}
	s.mu.Unlock()
	for i, l := range ls {
		if sems[i] != nil {
			sems[i].Release(l, status)
		}
	}
	return nil, nil
}

// Finish does nothing: CSRelease is a signal, not a process.
func (*CSRelease) Finish(Dispatcher, []any) error { return nil }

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
