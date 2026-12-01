package eventdispatch

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// Item is a queue item: [name, arg1, arg2, ...], as decoded from JSON.
type Item = []any

// ErrSwitchOff is returned by Dispatch while the dispatch switch is off
// (spec core.md#dispatch-switch).
var ErrSwitchOff = errors.New("eventdispatch: dispatch switch is off")

// ErrNotEnoughTokens is returned by the default Deserialize for an item
// with nothing after its name.
var ErrNotEnoughTokens = errors.New("eventdispatch: not enough tokens")

// ---------------------------------------------------------------------
// condition
// ---------------------------------------------------------------------

// Condition is the reference's condition variable (`<name>_cv`, the CS
// state's cs_cv): NotifyAll wakes every waiter. Read Generation before
// checking the condition, then Wait on it, so a notify in between is
// never lost.
type Condition struct {
	mu  sync.Mutex
	gen uint64
	ch  chan struct{}
}

// NewCondition returns a Condition.
func NewCondition() *Condition { return &Condition{ch: make(chan struct{})} }

// Generation counts the notifies so far.
func (c *Condition) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

func (c *Condition) waitChan(seen uint64) chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != seen {
		return nil
	}
	return c.ch
}

// Wait blocks until a notify after seen.
func (c *Condition) Wait(seen uint64) {
	if ch := c.waitChan(seen); ch != nil {
		<-ch
	}
}

// WaitTimeout is Wait, giving up after d; false on timeout.
func (c *Condition) WaitTimeout(seen uint64, d time.Duration) bool {
	ch := c.waitChan(seen)
	if ch == nil {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
		return true
	case <-t.C:
		return false
	}
}

// NotifyAll wakes every waiter. Safe from any goroutine.
func (c *Condition) NotifyAll() {
	c.mu.Lock()
	c.gen++
	close(c.ch)
	c.ch = make(chan struct{})
	c.mu.Unlock()
}

// ---------------------------------------------------------------------
// events
// ---------------------------------------------------------------------

// Event is one unit of work (spec core.md#lifecycle): the reference's
// Event. Embed CommonEvent (or SimEvent, RecordingEventBase) and
// implement Dispatch and Finish.
//
// Dispatch does the work on the event's own goroutine; its first result
// is the duration quote on a sim clock, ignored elsewhere. When it
// returns, Finish runs with the same arguments and decides what happens
// next. If Dispatch returns an error or panics, the event is released
// and Finish is not called; if Finish fails, the error is logged and the
// dispatch carries on (spec core.md#errors).
type Event interface {
	// Base returns the embedded EventBase.
	Base() *EventBase
	GetID() int
	Dispatch(ed Dispatcher, args []any) (any, error)
	Finish(ed Dispatcher, args []any) error
}

// EventBase holds what every event has: its id and blackboard (the
// reference constructor's arguments) and the dispatch it runs on.
type EventBase struct {
	EventID    int
	Blackboard *Blackboard

	// Set by the dispatch before the event's goroutine starts, and read
	// on it: no lock needed, so the base copies freely.
	eventDispatch  Dispatcher
	dispatchFailed bool
}

// NewEventBase is the reference's Event(event_id, blackboard).
func NewEventBase(eventID int, bb *Blackboard) EventBase {
	return EventBase{EventID: eventID, Blackboard: bb}
}

// Base returns b.
func (b *EventBase) Base() *EventBase { return b }

// GetID returns the event's id.
func (b *EventBase) GetID() int { return b.EventID }

// EventDispatch returns the dispatch the event runs on, once dispatched.
func (b *EventBase) EventDispatch() Dispatcher { return b.eventDispatch }

func (b *EventBase) setDispatch(d Dispatcher) { b.eventDispatch = d }

// DispatchFailed reports whether Dispatch failed: Finish is then skipped.
func (b *EventBase) DispatchFailed() bool { return b.dispatchFailed }

// CommonEvent is the reference's CommonEvent: embed it in an event
// whose type rejects an item with no tokens (the default).
type CommonEvent = EventBase

// NewCommonEvent is NewEventBase.
func NewCommonEvent(eventID int, bb *Blackboard) CommonEvent { return NewEventBase(eventID, bb) }

// Deserialized is what a Deserialize returns: the constructor arguments
// (EventID, Blackboard) and the dispatch arguments.
type Deserialized struct {
	EventID    int
	Blackboard *Blackboard
	Args       []any
}

// EventType is what the blackboard keeps under an event's name: the
// event's class, as Go can hold it (the reference stores the class
// itself, `blackboard["Greet"] = Greet`). New is the constructor;
// Deserialize is the class's static deserialize, nil for the default.
type EventType struct {
	New         func(eventID int, bb *Blackboard) Event
	Deserialize func(ed Dispatcher, bb *Blackboard, tokens []any) (Deserialized, error)
}

// NewEventType returns an EventType with the default deserialize.
func NewEventType(newEvent func(eventID int, bb *Blackboard) Event) *EventType {
	return &EventType{New: newEvent}
}

// DefaultDeserialize reserves an id and keeps every token as a dispatch
// argument; it rejects an item with no tokens.
func DefaultDeserialize(ed Dispatcher, bb *Blackboard, tokens []any) (Deserialized, error) {
	if len(tokens) < 1 {
		return Deserialized{}, ErrNotEnoughTokens
	}
	return Deserialized{EventID: ed.ReserveEventID(), Blackboard: bb, Args: tokens}, nil
}

func (t *EventType) deserialize(ed Dispatcher, bb *Blackboard, tokens []any) (Deserialized, error) {
	if t.Deserialize != nil {
		return t.Deserialize(ed, bb, tokens)
	}
	return DefaultDeserialize(ed, bb, tokens)
}

// EventName is the name an event's records carry: its type's name.
func EventName(ev Event) string {
	t := reflect.TypeOf(ev)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.Name()
}

// ---------------------------------------------------------------------
// logging and the stress seam
// ---------------------------------------------------------------------

// DiscardLogger logs nothing.
func DiscardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// SetHandoffHook sets a function called wherever work moves between
// goroutines: an event's dispatch and finish, a composite semaphore's
// Acquire and Release, the CS gate ("gate", "gate.wait", "gate.open")
// and a CSWait's cleanup ("cswait.cleanup"). It exists for stress
// testing (random delays there must never change an outcome); pass nil
// to remove it. Safe to call at any time.
func SetHandoffHook(fn func(site string)) {
	if fn == nil {
		handoffHook.Store(nil)
		return
	}
	handoffHook.Store(&fn)
}

var handoffHook atomic.Pointer[func(string)]

func handoff(site string) {
	if h := handoffHook.Load(); h != nil {
		(*h)(site)
	}
}

// ---------------------------------------------------------------------
// the root of the trunk
// ---------------------------------------------------------------------

// Dispatcher is the root level's hooks: what EventDispatch does, which
// every level and branch may override. A level calls its hooks through
// the outermost value (see Bind), so an override is always seen.
type Dispatcher interface {
	Dispatch(ev Event, args []any) error
	DispatchFinish(ev Event, args []any)
	ReserveEventID() int
	ReleaseEventID(id int)
	Core() *EventDispatch
}

// EventDispatch is the root level (spec trunk.md#eventdispatch): the
// reference's EventDispatch(blackboard, ed_id). Dispatch starts an event
// on its own goroutine; when its Dispatch returns, DispatchFinish calls
// Finish (unless Dispatch failed) and releases the event id. While the
// switch is off, Dispatch refuses (ErrSwitchOff).
//
// To branch, embed a level in a struct, override methods, and call Bind
// with the outer value so the level calls the overrides.
type EventDispatch struct {
	BB   *Blackboard
	EdID string
	Log  *slog.Logger

	self Dispatcher

	switchOn atomic.Bool

	regMu    sync.Mutex
	registry map[int]chan struct{} // live events (the reference's thread_registry)

	idMu    sync.Mutex
	idPool  []int
	idCount int
}

// NewEventDispatch is the reference's EventDispatch(blackboard, ed_id):
// it registers itself on bb under edID. bb may be nil.
func NewEventDispatch(bb *Blackboard, edID string) *EventDispatch {
	d := &EventDispatch{}
	d.init(bb, edID)
	d.Bind(d)
	return d
}

func (d *EventDispatch) init(bb *Blackboard, edID string) {
	d.BB = bb
	d.EdID = edID
	d.Log = slog.Default()
	d.registry = map[int]chan struct{}{}
	d.switchOn.Store(true)
}

func (d *EventDispatch) Core() *EventDispatch { return d }

// Bind makes self the value hooks are called on: the outermost struct of
// a branch. The level constructors bind the level itself.
func (d *EventDispatch) Bind(self Dispatcher) {
	d.self = self
	if d.BB != nil && d.EdID != "" {
		d.BB.Set(d.EdID, self) // register self on the blackboard
	}
}

// Self returns the value hooks are called on.
func (d *EventDispatch) Self() Dispatcher { return d.self }

// Blackboard returns the dispatch's blackboard.
func (d *EventDispatch) Blackboard() *Blackboard { return d.BB }

// SetSwitch turns the dispatch switch on or off.
func (d *EventDispatch) SetSwitch(on bool) { d.switchOn.Store(on) }

// Switch reports whether the dispatch switch is on.
func (d *EventDispatch) Switch() bool { return d.switchOn.Load() }

// LiveEvents is the number of events dispatched whose finish has not
// returned. It never blocks for long.
func (d *EventDispatch) LiveEvents() int {
	d.regMu.Lock()
	defer d.regMu.Unlock()
	return len(d.registry)
}

// RegisterLive marks an event live (levels that finish events themselves).
func (d *EventDispatch) RegisterLive(id int) {
	d.regMu.Lock()
	d.registry[id] = make(chan struct{})
	d.regMu.Unlock()
}

// UnregisterLive marks an event no longer live.
func (d *EventDispatch) UnregisterLive(id int) {
	d.regMu.Lock()
	if ch, ok := d.registry[id]; ok {
		close(ch)
		delete(d.registry, id)
	}
	d.regMu.Unlock()
}

// ReserveEventID returns an id unique among live events; ids are recycled.
func (d *EventDispatch) ReserveEventID() int {
	d.idMu.Lock()
	defer d.idMu.Unlock()
	if n := len(d.idPool); n > 0 {
		id := d.idPool[n-1]
		d.idPool = d.idPool[:n-1]
		return id
	}
	id := d.idCount
	d.idCount++
	return id
}

// ReleaseEventID returns id to the pool.
func (d *EventDispatch) ReleaseEventID(id int) {
	d.idMu.Lock()
	d.idPool = append(d.idPool, id)
	d.idMu.Unlock()
}

// Dispatch runs ev's Dispatch on its own goroutine, then the
// dispatch's DispatchFinish. It refuses while the switch is off.
func (d *EventDispatch) Dispatch(ev Event, args []any) error {
	if !d.Switch() {
		return ErrSwitchOff
	}
	b := ev.Base()
	b.setDispatch(d.self)
	d.RegisterLive(ev.GetID())
	go func() {
		handoff("dispatch")
		b.dispatchFailed = false
		if err := d.Guard("dispatch", ev, func() error { _, err := ev.Dispatch(d.self, args); return err }); err != nil {
			b.dispatchFailed = true
		}
		handoff("finish")
		d.self.DispatchFinish(ev, args)
	}()
	return nil
}

// DispatchFinish calls Finish unless Dispatch failed, then unregisters
// the event and releases its id.
func (d *EventDispatch) DispatchFinish(ev Event, args []any) {
	defer func() {
		d.UnregisterLive(ev.GetID())
		d.self.ReleaseEventID(ev.GetID())
	}()
	if ev.Base().DispatchFailed() {
		return
	}
	if re, ok := ev.(RecordingEvent); ok { // a dispatch that does not record: finish runs the outcome
		_ = d.Guard("finish", ev, func() error { return finishRecording(d.self, re, args) })
		return
	}
	_ = d.Guard("finish", ev, func() error { return ev.Finish(d.self, args) })
}

// Guard runs fn, logging an error or a panic, which it returns.
func (d *EventDispatch) Guard(stage string, ev Event, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			d.Log.Error("eventdispatch: event panicked", "dispatch", d.EdID, "stage", stage,
				"event", EventName(ev), "id", ev.GetID(), "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
		}
	}()
	if err = fn(); err != nil {
		d.Log.Error("eventdispatch: event failed", "dispatch", d.EdID, "stage", stage,
			"event", EventName(ev), "id", ev.GetID(), "err", err)
	}
	return err
}

// InternalLog logs a debug message.
func (d *EventDispatch) InternalLog(msg string, kv ...any) {
	d.Log.Debug("eventdispatch: "+msg, append([]any{"dispatch", d.EdID}, kv...)...)
}
