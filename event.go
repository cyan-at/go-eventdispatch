package eventdispatch

import (
	"errors"
	"sync"
	"sync/atomic"
)

// Item is a queue item: [name, arg1, arg2, ...].
type Item = []any

// Event is one unit of work (spec core.md#lifecycle).
//
// Dispatch does the work on the event's own goroutine; an event that
// blocks in Dispatch never blocks other events. When Dispatch returns,
// Finish runs with the same arguments and decides what happens next,
// typically by enqueuing items through env.
//
// If Dispatch returns an error or panics, the event is released and
// Finish is not called. If Finish returns an error or panics, the error
// is logged and the dispatcher carries on (spec core.md#errors).
type Event interface {
	Dispatch(env *Env, args []any) error
	Finish(env *Env, args []any) error
}

// Env is an event's view of the dispatcher it runs on.
type Env struct {
	// ID is the event's id, unique among live events on its dispatcher.
	ID int
	// Name is the registry name the event was dispatched under.
	Name string
	// Blackboard is the dispatcher's blackboard.
	Blackboard *Blackboard
	// Dispatcher is the dispatcher the event runs on.
	Dispatcher *Dispatcher
}

// Enqueue appends items to the event's dispatcher's queue.
func (e *Env) Enqueue(items ...Item) { e.Dispatcher.Enqueue(items...) }

// Deserializer turns an item's arguments (everything after the name)
// into the event's dispatch arguments, or rejects the item.
type Deserializer func(args []any) ([]any, error)

// ErrNoArguments is returned by DefaultDeserialize for an item with
// nothing after its name.
var ErrNoArguments = errors.New("eventdispatch: item has no arguments")

// DefaultDeserialize passes the arguments through unchanged and rejects
// an item with no arguments (spec queue.md#deserialize).
func DefaultDeserialize(args []any) ([]any, error) {
	if len(args) < 1 {
		return nil, ErrNoArguments
	}
	return args, nil
}

// AnyArguments passes the arguments through unchanged and accepts an
// item with none.
func AnyArguments(args []any) ([]any, error) { return args, nil }

type registration struct {
	newEvent    func() Event
	deserialize Deserializer
}

// Registry maps registry names to event constructors. It is safe for
// concurrent use.
type Registry struct {
	mu sync.RWMutex
	m  map[string]registration
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry { return &Registry{m: map[string]registration{}} }

// Register registers newEvent under name, with DefaultDeserialize.
func (r *Registry) Register(name string, newEvent func() Event) {
	r.RegisterWith(name, newEvent, DefaultDeserialize)
}

// RegisterWith registers newEvent under name, with its own Deserializer.
func (r *Registry) RegisterWith(name string, newEvent func() Event, deserialize Deserializer) {
	if deserialize == nil {
		deserialize = DefaultDeserialize
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[name] = registration{newEvent: newEvent, deserialize: deserialize}
}

func (r *Registry) lookup(name string) (registration, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	reg, ok := r.m[name]
	return reg, ok
}

// SetHandoffHook sets a function called at every point where work moves
// between goroutines: before an event's Finish, a composite semaphore's
// Acquire and Release, the CS gate (sites "gate", "gate.wait",
// "gate.open") and a CSWait's cleanup ("cswait.cleanup"). It exists for
// stress testing (random delays there must never change an outcome);
// pass nil to remove it. Safe to call at any time.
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
