package eventdispatch

import (
	"errors"
	"fmt"
	"sync"
)

// ErrRightWaiting is returned by Acquire when the identifier is already
// waiting on the semaphore.
var ErrRightWaiting = errors.New("eventdispatch: right is already waiting")

// rollover: the round counter wraps here (spec cs.md#rounds).
const rollover = 100

// CompositeSemaphore releases every waiting right once each of its
// lefts has been released in the current round (spec
// cs.md#composite-semaphore).
type CompositeSemaphore struct {
	// left side, guarded by leftMu
	leftMu    sync.Mutex
	roundDone *sync.Cond // on leftMu: a round in progress has ended
	counters  map[string]int
	tick      int
	keyCount  int
	inRound   bool // some left has been released this round

	// right side, guarded by rightMu
	rightMu sync.Mutex
	rights  map[string]*right

	// CSWaits using this semaphore; guarded by the dispatcher's CS lock
	users int
}

type right struct {
	status any
	done   chan struct{}
}

// NewCompositeSemaphore returns a semaphore over lefts.
func NewCompositeSemaphore(lefts []string) *CompositeSemaphore {
	cs := &CompositeSemaphore{
		counters: map[string]int{},
		tick:     1,
		rights:   map[string]*right{},
	}
	cs.roundDone = sync.NewCond(&cs.leftMu)
	for _, l := range lefts {
		cs.counters[l] = 0
	}
	cs.keyCount = len(cs.counters)
	return cs
}

// tickLeft advances k's counter to this round; false if k has already
// been released this round.
func (cs *CompositeSemaphore) tickLeft(k string) bool {
	v := cs.counters[k]
	switch {
	case cs.tick > v:
		cs.counters[k] = v + 1
		return true
	case cs.tick < v: // the round counter wrapped
		cs.counters[k] = 0
		return true
	default:
		return false
	}
}

// Release releases left k for the current round. If that completes the
// round, every waiting right is released with status (1 if status is
// nil), and a new round begins. A key that is not a left does nothing.
func (cs *CompositeSemaphore) Release(k string, status any) {
	handoff("semaphore.release")
	cs.leftMu.Lock()
	defer cs.leftMu.Unlock()
	if _, ok := cs.counters[k]; !ok || !cs.tickLeft(k) {
		return
	}
	cs.inRound = true
	if cs.keyCount > 0 {
		cs.keyCount--
	}
	if cs.keyCount > 0 {
		return
	}
	if status == nil {
		status = 1
	}
	// the cut point: take exactly the rights waiting now, O(1); a right
	// that acquires after this waits for the next round
	cs.rightMu.Lock()
	rights := cs.rights
	cs.rights = map[string]*right{}
	cs.rightMu.Unlock()
	for _, r := range rights {
		r.status = status
		close(r.done)
	}
	cs.tick = (cs.tick + 1) % rollover
	cs.keyCount = len(cs.counters)
	cs.inRound = false
	cs.roundDone.Broadcast()
}

// Acquire registers the right id and blocks until a round releases it,
// returning the round's status. onRegistered, if not nil, is called once
// the right is waiting (registered, about to block): a round that
// completes after that releases it.
func (cs *CompositeSemaphore) Acquire(id string, onRegistered func()) (any, error) {
	handoff("semaphore.acquire")
	cs.rightMu.Lock()
	if _, ok := cs.rights[id]; ok {
		cs.rightMu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrRightWaiting, id)
	}
	r := &right{done: make(chan struct{})}
	cs.rights[id] = r
	cs.rightMu.Unlock()
	if onRegistered != nil {
		onRegistered()
	}
	<-r.done
	return r.status, nil
}

// releaseAll releases every waiting right with status, without a round
// (used to clear CS waits).
func (cs *CompositeSemaphore) releaseAll(status any) {
	cs.rightMu.Lock()
	rights := cs.rights
	cs.rights = map[string]*right{}
	cs.rightMu.Unlock()
	for _, r := range rights {
		r.status = status
		close(r.done)
	}
}

// Waiting reports whether the right id is waiting.
func (cs *CompositeSemaphore) Waiting(id string) bool {
	cs.rightMu.Lock()
	defer cs.rightMu.Unlock()
	_, ok := cs.rights[id]
	return ok
}

// AddLeft adds a left. If a round is in progress, it waits for the round
// to end: lefts change only between rounds.
func (cs *CompositeSemaphore) AddLeft(k string) {
	cs.leftMu.Lock()
	defer cs.leftMu.Unlock()
	for cs.inRound {
		cs.roundDone.Wait()
	}
	if _, ok := cs.counters[k]; ok {
		return
	}
	cs.counters[k] = ((cs.tick-1)%rollover + rollover) % rollover
	cs.keyCount++
}

// ClearLeft removes a left (a key that is not a left does nothing). If
// a round is in progress, it waits for the round to end.
func (cs *CompositeSemaphore) ClearLeft(k string) {
	cs.leftMu.Lock()
	defer cs.leftMu.Unlock()
	for cs.inRound {
		cs.roundDone.Wait()
	}
	if _, ok := cs.counters[k]; !ok {
		return
	}
	delete(cs.counters, k)
	cs.keyCount--
}
