package eventdispatch

import (
	"errors"
	"fmt"
	"sync"
)

// MaxEventID: queue-level event ids cycle modulo it (spec queue.md#event-ids).
const MaxEventID = 30000

// BlackboardQueue is the list under `<name>_queue`: producers append
// items from any goroutine, then notify `<name>_cv`.
type BlackboardQueue struct {
	mu    sync.Mutex
	items []Item
}

// Add appends items.
func (q *BlackboardQueue) Add(items ...Item) {
	q.mu.Lock()
	q.items = append(q.items, items...)
	q.mu.Unlock()
}

// TakeAll takes everything queued, in order.
func (q *BlackboardQueue) TakeAll() []Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.items
	q.items = nil
	return out
}

// TakeIf takes the items pick chooses, in order; the rest stay queued.
func (q *BlackboardQueue) TakeIf(pick func(Item) bool) []Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	var taken, rest []Item
	for _, it := range q.items {
		if pick(it) {
			taken = append(taken, it)
		} else {
			rest = append(rest, it)
		}
	}
	q.items = rest
	return taken
}

// Len is the number of items queued.
func (q *BlackboardQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// QueueHooks are the queue level's hooks (spec trunk.md#blackboardqueuecved).
type QueueHooks interface {
	Dispatcher
	Idle(bb *Blackboard) bool
	PriorCb(bb *Blackboard) bool
	Drain(bb *Blackboard)
	DoDispatch(bb *Blackboard, item Item) bool
	PostCb(bb *Blackboard)
	AfterDrain(bb *Blackboard, gateOpen bool)
	QueueLevel() *BlackboardQueueCVED
}

// BlackboardQueueCVED is the queue level (spec
// trunk.md#blackboardqueuecved): the reference's
// BlackboardQueueCVED(blackboard, name). Producers append items to
// `<name>_queue` and notify `<name>_cv` (or call Enqueue); Run drains
// the whole queue on each wake. Hooks: Idle, PriorCb (false closes the
// gate this cycle), Drain, DoDispatch, PostCb, AfterDrain.
type BlackboardQueueCVED struct {
	EventDispatch

	Name      string
	HbKey     string
	CvName    string
	QueueName string

	hooks QueueHooks

	idMu       sync.Mutex
	eventIDMax int

	startMu sync.Mutex
	done    chan struct{}
}

// NewBlackboardQueueCVED is the reference's BlackboardQueueCVED(blackboard, name).
func NewBlackboardQueueCVED(bb *Blackboard, name string) *BlackboardQueueCVED {
	d := &BlackboardQueueCVED{}
	d.initQueue(bb, name)
	d.Bind(d)
	return d
}

func (d *BlackboardQueueCVED) initQueue(bb *Blackboard, name string) {
	d.init(bb, name+"_dispatch")
	d.RegisterBlackboardAssets(bb, name)
}

// QueueLevel returns the queue level.
func (d *BlackboardQueueCVED) QueueLevel() *BlackboardQueueCVED { return d }

// Bind makes self the value hooks are called on (see EventDispatch.Bind).
func (d *BlackboardQueueCVED) Bind(self QueueHooks) {
	d.hooks = self
	d.EventDispatch.Bind(self)
}

// RegisterBlackboardAssets creates (if absent) `<name>_hb`, `<name>_cv`
// and `<name>_queue`.
func (d *BlackboardQueueCVED) RegisterBlackboardAssets(bb *Blackboard, name string) {
	d.Name = name
	d.HbKey = name + "_hb"
	bb.GetOrSet(d.HbKey, func() any { return true })
	d.CvName = name + "_cv"
	bb.GetOrSet(d.CvName, func() any { return NewCondition() })
	d.QueueName = name + "_queue"
	bb.GetOrSet(d.QueueName, func() any { return &BlackboardQueue{} })
}

// Queue is `<name>_queue`.
func (d *BlackboardQueueCVED) Queue() *BlackboardQueue {
	return d.BB.MustGet(d.QueueName).(*BlackboardQueue)
}

// Cv is `<name>_cv`.
func (d *BlackboardQueueCVED) Cv() *Condition { return d.BB.MustGet(d.CvName).(*Condition) }

// ReserveEventID: ids cycle modulo MaxEventID.
func (d *BlackboardQueueCVED) ReserveEventID() int {
	d.idMu.Lock()
	defer d.idMu.Unlock()
	id := d.eventIDMax
	d.eventIDMax = (d.eventIDMax + 1) % MaxEventID
	return id
}

// ReleaseEventID does nothing: queue-level ids cycle.
func (d *BlackboardQueueCVED) ReleaseEventID(int) {}

// Idle: no work, so Run may wait.
func (d *BlackboardQueueCVED) Idle(bb *Blackboard) bool {
	return bb.MustGet(d.QueueName).(*BlackboardQueue).Len() == 0
}

// PriorCb runs before each drain; false closes the gate for this cycle.
func (d *BlackboardQueueCVED) PriorCb(*Blackboard) bool { return true }

// Drain takes every queued item, in order, and passes each to DoDispatch.
func (d *BlackboardQueueCVED) Drain(bb *Blackboard) {
	q := bb.MustGet(d.QueueName).(*BlackboardQueue)
	for {
		batch := q.TakeAll()
		if len(batch) == 0 {
			return
		}
		for _, it := range batch {
			if !d.hooks.DoDispatch(bb, it) {
				d.InternalLog("failed dispatching", "item", fmt.Sprint(it))
			}
		}
	}
}

// DoDispatch deserializes, constructs and dispatches one item; false
// (logged) on any failure.
func (d *BlackboardQueueCVED) DoDispatch(bb *Blackboard, item Item) bool {
	if err := d.QueueDoDispatch(bb, item); err != nil {
		d.Log.Warn("eventdispatch: failed dispatch", "dispatch", d.EdID, "item", fmt.Sprint(item), "err", err)
		return false
	}
	return true
}

// QueueDoDispatch is the queue level's DoDispatch, which no override
// replaces: levels call it to dispatch threaded.
func (d *BlackboardQueueCVED) QueueDoDispatch(bb *Blackboard, item Item) error {
	t, err := lookup(bb, item)
	if err != nil {
		return err
	}
	ds, err := t.deserialize(d.hooks, bb, item[1:])
	if err != nil {
		return err
	}
	return d.hooks.Dispatch(t.New(ds.EventID, ds.Blackboard), ds.Args)
}

func lookup(bb *Blackboard, item Item) (*EventType, error) {
	if len(item) == 0 {
		return nil, errors.New("empty item")
	}
	name, ok := item[0].(string)
	if !ok {
		return nil, fmt.Errorf("item name %v is not a string", item[0])
	}
	t, ok := bb.MustGet(name).(*EventType)
	if !ok {
		return nil, fmt.Errorf("no event type registered as %q", name)
	}
	return t, nil
}

// PostCb runs after the drain, in the same cycle.
func (d *BlackboardQueueCVED) PostCb(*Blackboard) {}

// AfterDrain runs once per cycle, after the drain; gateOpen is PriorCb's verdict.
func (d *BlackboardQueueCVED) AfterDrain(*Blackboard, bool) {}

func (d *BlackboardQueueCVED) hb(bb *Blackboard) bool { return bb.MustGet(d.HbKey) == true }

// Run is the drain loop: wait while Idle, then one cycle -- PriorCb, and
// if the gate is open Drain and PostCb -- then AfterDrain. It returns
// once `<name>_hb` is false and there is no work left.
func (d *BlackboardQueueCVED) Run(bb *Blackboard, prefix string) {
	cv := bb.MustGet(d.CvName).(*Condition)
	h := d.hooks
	for d.hb(bb) {
		for {
			seen := cv.Generation()
			if !(d.hb(bb) && h.Idle(bb)) {
				break
			}
			cv.Wait(seen)
		}
		if h.Idle(bb) {
			break // woken by the shutdown, with no work left
		}
		gateOpen := h.PriorCb(bb)
		if gateOpen {
			h.Drain(bb)
			h.PostCb(bb)
		}
		h.AfterDrain(bb, gateOpen)
	}
}

// Enqueue appends items to `<name>_queue` and notifies `<name>_cv`.
// Safe from any goroutine.
func (d *BlackboardQueueCVED) Enqueue(items ...Item) {
	if len(items) == 0 {
		return
	}
	d.Queue().Add(items...)
	d.Cv().NotifyAll()
}

// Notify wakes Run to look at Idle and the gate again.
func (d *BlackboardQueueCVED) Notify() { d.Cv().NotifyAll() }

// QueueLen is the number of items queued.
func (d *BlackboardQueueCVED) QueueLen() int { return d.Queue().Len() }

// Start runs Run on a goroutine (once).
func (d *BlackboardQueueCVED) Start() {
	d.startMu.Lock()
	defer d.startMu.Unlock()
	if d.done != nil {
		return
	}
	d.BB.Set(d.HbKey, true)
	done := make(chan struct{})
	d.done = done
	go func() {
		defer close(done)
		d.Run(d.BB, "")
	}()
}

// Stop sets `<name>_hb` false and wakes Run, which returns once idle.
// Events already dispatched are not interrupted.
func (d *BlackboardQueueCVED) Stop() {
	d.BB.Set(d.HbKey, false)
	d.Notify()
}

// Done is closed when the Run started by Start returns (nil before Start).
func (d *BlackboardQueueCVED) Done() <-chan struct{} {
	d.startMu.Lock()
	defer d.startMu.Unlock()
	return d.done
}

// Enqueue appends items to ed's queue, when ed has one (a queue level or
// below): what an event's Finish calls to hand off to the next event.
func Enqueue(ed Dispatcher, items ...Item) error {
	q, ok := ed.(QueueHooks)
	if !ok {
		return errors.New("eventdispatch: this dispatch has no queue")
	}
	q.QueueLevel().Enqueue(items...)
	return nil
}
