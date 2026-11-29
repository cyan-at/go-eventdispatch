package eventdispatch

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// ErrSwitchOff is returned when dispatching while the dispatch switch is
// off (spec core.md#dispatch-switch).
var ErrSwitchOff = errors.New("eventdispatch: dispatch switch is off")

// maxEventID: queue dispatch ids wrap after maxEventID-1 (spec
// queue.md#event-ids).
const maxEventID = 30000

// Dispatcher is a queue dispatch (spec queue.md): producers Enqueue
// items, and Run drains the queue completely on every wake, dispatching
// each item. With WithCS it also runs the CS gate (spec queue.md#cs-gate)
// and provides CSWait and CSRelease.
type Dispatcher struct {
	name     string
	bb       *Blackboard
	registry *Registry
	log      *slog.Logger

	// queue, guarded by mu; cond wakes Run
	mu      sync.Mutex
	cond    *sync.Cond
	queue   []Item
	running bool
	stopped chan struct{}

	nextID int // guarded by mu (ids are reserved in drain order)

	switchMu sync.Mutex
	switchOn bool

	liveMu sync.Mutex
	live   map[int]string // event id -> registry name

	queued atomic.Int64 // len(queue), readable without mu
	nlive  atomic.Int64 // len(live)

	cs *csState // nil unless WithCS
}

// Option configures a Dispatcher.
type Option func(*Dispatcher)

// WithBlackboard shares bb instead of a new Blackboard.
func WithBlackboard(bb *Blackboard) Option { return func(d *Dispatcher) { d.bb = bb } }

// WithRegistry shares r instead of a new Registry.
func WithRegistry(r *Registry) Option { return func(d *Dispatcher) { d.registry = r } }

// WithLogger logs through l. The default logs errors to stderr.
func WithLogger(l *slog.Logger) Option { return func(d *Dispatcher) { d.log = l } }

// WithCS enables the composite semaphore: the CS gate, and CSWait and
// CSRelease registered under those names (spec cs.md).
func WithCS() Option { return func(d *Dispatcher) { d.cs = newCSState() } }

// DiscardLogger logs nothing.
func DiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// New returns a Dispatcher named name. It registers itself on its
// blackboard as "<name>_dispatch" (spec queue.md#blackboard-keys).
func New(name string, opts ...Option) *Dispatcher {
	d := &Dispatcher{
		name:     name,
		running:  true,
		stopped:  make(chan struct{}),
		switchOn: true,
		live:     map[int]string{},
	}
	d.cond = sync.NewCond(&d.mu)
	for _, o := range opts {
		o(d)
	}
	if d.bb == nil {
		d.bb = NewBlackboard()
	}
	if d.registry == nil {
		d.registry = NewRegistry()
	}
	if d.log == nil {
		d.log = slog.Default()
	}
	if d.cs != nil {
		d.registry.Register("CSWait", func() Event { return &CSWait{} })
		d.registry.Register("CSRelease", func() Event { return &CSRelease{} })
	}
	d.bb.Set(name+"_dispatch", d)
	return d
}

// Name returns the dispatcher's name.
func (d *Dispatcher) Name() string { return d.name }

// Blackboard returns the dispatcher's blackboard.
func (d *Dispatcher) Blackboard() *Blackboard { return d.bb }

// Registry returns the dispatcher's registry.
func (d *Dispatcher) Registry() *Registry { return d.registry }

// Register registers newEvent under name, with DefaultDeserialize.
func (d *Dispatcher) Register(name string, newEvent func() Event) {
	d.registry.Register(name, newEvent)
}

// Enqueue appends items to the queue in one batch and wakes Run. Safe
// from any goroutine.
func (d *Dispatcher) Enqueue(items ...Item) {
	if len(items) == 0 {
		return
	}
	d.mu.Lock()
	d.queue = append(d.queue, items...)
	d.queued.Store(int64(len(d.queue)))
	d.cond.Signal()
	d.mu.Unlock()
}

// SetSwitch turns the dispatch switch on or off. While it is off,
// dispatching fails and items are dropped.
func (d *Dispatcher) SetSwitch(on bool) {
	d.switchMu.Lock()
	defer d.switchMu.Unlock()
	d.switchOn = on
}

// Switch reports whether the dispatch switch is on.
func (d *Dispatcher) Switch() bool {
	d.switchMu.Lock()
	defer d.switchMu.Unlock()
	return d.switchOn
}

// QueueLen is the number of queued items. It never blocks.
func (d *Dispatcher) QueueLen() int { return int(d.queued.Load()) }

// Live is the number of events dispatched and not yet released. It
// never blocks.
func (d *Dispatcher) Live() int { return int(d.nlive.Load()) }

// Stop makes Run return after its current drain. Events already
// dispatched are not interrupted.
func (d *Dispatcher) Stop() {
	d.mu.Lock()
	d.running = false
	d.cond.Broadcast()
	d.mu.Unlock()
}

// Done is closed when Run returns.
func (d *Dispatcher) Done() <-chan struct{} { return d.stopped }

// Run drains the queue until Stop. Call it once, typically as
// `go d.Run()`.
func (d *Dispatcher) Run() {
	defer close(d.stopped)
	for {
		gateOpen, ok := d.cycle()
		if !ok {
			return
		}
		d.afterDrain(gateOpen)
	}
}

// cycle waits while idle, then runs one cycle under the queue lock: the
// gate, the drain. ok is false at shutdown. The lock is released on
// every exit, including a panic in a hook.
func (d *Dispatcher) cycle() (gateOpen bool, ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for d.running && d.idle() {
		d.cond.Wait()
	}
	if d.idle() { // woken by Stop with no work left
		return false, false
	}
	gateOpen = d.gate()
	if gateOpen {
		d.drain()
	}
	return gateOpen, true
}

// idle: no work, so Run may wait. Called with mu held.
func (d *Dispatcher) idle() bool { return len(d.queue) == 0 }

// gate runs before the drain; false closes it for this cycle. Called
// with mu held.
func (d *Dispatcher) gate() bool {
	if d.cs != nil {
		d.csGate()
	}
	return true
}

// afterDrain runs once per cycle with mu released.
func (d *Dispatcher) afterDrain(gateOpen bool) {}

// drain takes every queued item, a batch at a time, and dispatches it.
// Called with mu held.
func (d *Dispatcher) drain() {
	for len(d.queue) > 0 {
		batch := d.queue
		d.queue = nil
		d.queued.Store(0)
		for _, item := range batch {
			if err := d.dispatchItem(item); err != nil {
				d.log.Warn("eventdispatch: item failed",
					"dispatcher", d.name, "item", fmt.Sprint(item), "err", err)
			}
		}
	}
}

// dispatchItem looks up, deserializes, constructs and dispatches one
// item. Called with mu held (it reserves an id).
func (d *Dispatcher) dispatchItem(item Item) error {
	if len(item) == 0 {
		return errors.New("empty item")
	}
	name, ok := item[0].(string)
	if !ok {
		return fmt.Errorf("item name %v is not a string", item[0])
	}
	reg, ok := d.registry.lookup(name)
	if !ok {
		return fmt.Errorf("no event registered as %q", name)
	}
	args, err := reg.deserialize(item[1:])
	if err != nil {
		return err
	}
	ev := reg.newEvent()
	id := d.reserveID()
	env := &Env{ID: id, Name: name, Blackboard: d.bb, Dispatcher: d}
	return d.dispatch(ev, env, args)
}

func (d *Dispatcher) reserveID() int {
	id := d.nextID
	d.nextID = (d.nextID + 1) % maxEventID
	return id
}

// dispatch starts ev on its own goroutine, if the switch is on.
func (d *Dispatcher) dispatch(ev Event, env *Env, args []any) error {
	d.switchMu.Lock()
	defer d.switchMu.Unlock()
	if !d.switchOn {
		return ErrSwitchOff
	}
	d.liveMu.Lock()
	d.live[env.ID] = env.Name
	d.nlive.Store(int64(len(d.live)))
	d.liveMu.Unlock()
	go d.runEvent(ev, env, args)
	return nil
}

// runEvent: Dispatch, then Finish unless Dispatch failed; the event is
// released either way.
func (d *Dispatcher) runEvent(ev Event, env *Env, args []any) {
	defer d.release(env) // live until Finish has returned (or Dispatch failed)
	failed := !d.guard("dispatch", env, func() error { return ev.Dispatch(env, args) })
	handoff("finish")
	if !failed {
		d.guard("finish", env, func() error { return ev.Finish(env, args) })
	}
}

// release: the event is no longer live. Queue dispatch ids are not
// pooled, so there is no id to give back.
func (d *Dispatcher) release(env *Env) {
	d.liveMu.Lock()
	delete(d.live, env.ID)
	d.nlive.Store(int64(len(d.live)))
	d.liveMu.Unlock()
}

// guard runs fn, logging an error or a panic; true when fn succeeded.
func (d *Dispatcher) guard(stage string, env *Env, fn func() error) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			d.log.Error("eventdispatch: event panicked",
				"dispatcher", d.name, "stage", stage, "event", env.Name,
				"id", env.ID, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			ok = false
		}
	}()
	if err := fn(); err != nil {
		d.log.Error("eventdispatch: event failed",
			"dispatcher", d.name, "stage", stage, "event", env.Name,
			"id", env.ID, "err", err)
		return false
	}
	return true
}
