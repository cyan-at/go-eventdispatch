package eventdispatch

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// Clocked is a dispatch with a clock: the sim and wall-clock levels.
type Clocked interface {
	Now() float64
}

// ClockedEvent is the reference's ClockedEvent: an event whose dispatch
// stamps StartedAt and QuotedDuration. Embed it (or SimEvent).
type ClockedEvent struct {
	EventBase

	// Stamped before the event's code runs: no lock needed.
	startedAt      *float64
	quotedDuration *float64
}

// NewClockedEvent is the reference's ClockedEvent(event_id, blackboard).
func NewClockedEvent(eventID int, bb *Blackboard) ClockedEvent {
	return ClockedEvent{EventBase: NewEventBase(eventID, bb)}
}

// Clocked returns the embedded ClockedEvent.
func (e *ClockedEvent) Clocked() *ClockedEvent { return e }

// StartedAt is the clock time the event started, if stamped.
func (e *ClockedEvent) StartedAt() (float64, bool) {
	if e.startedAt == nil {
		return 0, false
	}
	return *e.startedAt, true
}

// QuotedDuration is the event's duration quote, if stamped.
func (e *ClockedEvent) QuotedDuration() (float64, bool) {
	if e.quotedDuration == nil {
		return 0, false
	}
	return *e.quotedDuration, true
}

func (e *ClockedEvent) stamp(startedAt float64, quote *float64) {
	e.startedAt = &startedAt
	e.quotedDuration = quote
}

// Now is the dispatch's clock, if it has one.
func (e *ClockedEvent) Now() (float64, bool) {
	if c, ok := e.EventDispatch().(Clocked); ok {
		return c.Now(), true
	}
	return 0, false
}

// Elapsed is clock time since the event started.
func (e *ClockedEvent) Elapsed() (float64, bool) {
	now, ok := e.Now()
	s, ok2 := e.StartedAt()
	if !ok || !ok2 {
		return 0, false
	}
	return now - s, true
}

// Progress is elapsed over the quoted duration, when the quote is positive.
func (e *ClockedEvent) Progress() (float64, bool) {
	el, ok := e.Elapsed()
	q, ok2 := e.QuotedDuration()
	if !ok || !ok2 || q <= 0 {
		return 0, false
	}
	return el / q, true
}

type clockedEvent interface {
	Event
	Clocked() *ClockedEvent
}

// SimEvent is the reference's SimEvent: an event on the sim clock. Its
// Dispatch returns the duration (a number >= 0) and keeps the
// arguments; Finish is the completion step.
type SimEvent = ClockedEvent

// NewSimEvent is NewClockedEvent.
func NewSimEvent(eventID int, bb *Blackboard) SimEvent { return NewClockedEvent(eventID, bb) }

// SimHooks are the sim level's hooks (spec trunk.md#simclockcsbqcved).
type SimHooks interface {
	QueueHooks
	StepWorld(from, to float64)
	EngineAttached() bool
	Cancel(eventID int) bool
	SimLevel() *SimClockCSBQCVED
}

type scheduled struct {
	at    float64
	seq   int64
	event Event
	args  []any
}

// SimClockCSBQCVED is the sim level (spec trunk.md#simclockcsbqcved):
// the reference's SimClockCSBQCVED(blackboard, name). Its clock starts
// at 0 and moves only when an event completes; Run fires one completion
// per cycle, soonest first, ties in quote order. A branch that steps an
// engine overrides StepWorld and EngineAttached.
type SimClockCSBQCVED struct {
	CSBQCVED

	simHooks SimHooks

	simMu         sync.Mutex
	now           float64
	pending       map[int]*scheduled
	seq           int64
	csOutstanding map[string]bool
}

// NewSimClockCSBQCVED is the reference's SimClockCSBQCVED(blackboard, name).
func NewSimClockCSBQCVED(bb *Blackboard, name string) *SimClockCSBQCVED {
	d := &SimClockCSBQCVED{}
	d.initSim(bb, name)
	d.Bind(d)
	return d
}

func (d *SimClockCSBQCVED) initSim(bb *Blackboard, name string) {
	d.initCS(bb, name)
	d.pending = map[int]*scheduled{}
	d.csOutstanding = map[string]bool{}
}

// SimLevel returns the sim level.
func (d *SimClockCSBQCVED) SimLevel() *SimClockCSBQCVED { return d }

// Bind makes self the value hooks are called on (see EventDispatch.Bind).
func (d *SimClockCSBQCVED) Bind(self SimHooks) {
	d.simHooks = self
	d.CSBQCVED.Bind(self)
}

// Now is the sim clock.
func (d *SimClockCSBQCVED) Now() float64 {
	d.simMu.Lock()
	defer d.simMu.Unlock()
	return d.now
}

// SetNow sets the sim clock (levels that settle it).
func (d *SimClockCSBQCVED) SetNow(t float64) {
	d.simMu.Lock()
	d.now = t
	d.simMu.Unlock()
}

func isCS(it Item) bool { return len(it) > 0 && (it[0] == "CSWait" || it[0] == "CSRelease") }

// DoDispatch quotes the event inline and schedules its completion; the
// CS pair dispatches threaded.
func (d *SimClockCSBQCVED) DoDispatch(bb *Blackboard, item Item) bool {
	if isCS(item) {
		return d.BlackboardQueueCVED.DoDispatch(bb, item)
	}
	if err := d.schedule(bb, item); err != nil {
		d.Log.Warn("eventdispatch: failed dispatch", "dispatch", d.EdID, "item", fmt.Sprint(item), "err", err)
		return false
	}
	return true
}

func (d *SimClockCSBQCVED) schedule(bb *Blackboard, item Item) (err error) {
	t, err := lookup(bb, item)
	if err != nil {
		return err
	}
	ds, err := t.deserialize(d.simHooks, bb, item[1:])
	if err != nil {
		return err
	}
	ev := t.New(ds.EventID, ds.Blackboard)
	if !d.Switch() {
		return ErrSwitchOff
	}
	ev.Base().setDispatch(d.simHooks)
	// Dispatch's return is the duration: it quotes and keeps the arguments
	var quote any
	if gerr := d.Guard("dispatch", ev, func() error { var e error; quote, e = ev.Dispatch(d.simHooks, ds.Args); return e }); gerr != nil {
		return gerr
	}
	duration, ok := asFloat(quote)
	if !ok || math.IsNaN(duration) || math.IsInf(duration, 0) || duration < 0 {
		return fmt.Errorf("sim-time protocol: Dispatch must return a duration >= 0, got %v", quote)
	}
	d.simMu.Lock()
	defer d.simMu.Unlock()
	if c, ok := ev.(clockedEvent); ok {
		c.Clocked().stamp(d.now, &duration)
	}
	d.pending[ev.GetID()] = &scheduled{at: d.now + duration, seq: d.seq, event: ev, args: ds.Args}
	d.seq++
	return nil
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

// StepWorld steps the world from `from` to `to`. Base: no world. Engine
// branches override it, and EngineAttached.
func (d *SimClockCSBQCVED) StepWorld(from, to float64) {}

// EngineAttached reports whether StepWorld steps an engine: then a
// settled clock cannot move back. Override it with StepWorld.
func (d *SimClockCSBQCVED) EngineAttached() bool { return false }

// AdvanceOne fires the soonest scheduled completion; its event id, or false.
func (d *SimClockCSBQCVED) AdvanceOne() (int, bool) {
	// taking it is one step: a cancel from now on is a no-op
	d.simMu.Lock()
	var next *scheduled
	for _, s := range d.pending {
		if next == nil || s.at < next.at || (s.at == next.at && s.seq < next.seq) {
			next = s
		}
	}
	if next == nil {
		d.simMu.Unlock()
		return 0, false
	}
	delete(d.pending, next.event.GetID())
	from := d.now
	d.simMu.Unlock()
	d.simHooks.StepWorld(from, next.at)
	d.SetNow(next.at)
	d.RegisterLive(next.event.GetID())
	handoff("finish")
	d.simHooks.DispatchFinish(next.event, next.args)
	return next.event.GetID(), true
}

// TakePending removes a scheduled completion; its event and arguments.
func (d *SimClockCSBQCVED) TakePending(eventID int) (Event, []any, bool) {
	d.simMu.Lock()
	defer d.simMu.Unlock()
	s, ok := d.pending[eventID]
	if !ok {
		return nil, nil, false
	}
	delete(d.pending, eventID)
	return s.event, s.args, true
}

// Cancel removes a scheduled completion: the event never finishes. An
// unknown id does nothing.
func (d *SimClockCSBQCVED) Cancel(eventID int) bool {
	_, _, ok := d.TakePending(eventID)
	return ok
}

// HasPending reports whether a completion is scheduled.
func (d *SimClockCSBQCVED) HasPending() bool { return d.ScheduledEvents() > 0 }

// ScheduledEvents is the number of completions scheduled and not yet
// fired or cancelled.
func (d *SimClockCSBQCVED) ScheduledEvents() int {
	d.simMu.Lock()
	defer d.simMu.Unlock()
	return len(d.pending)
}

// TimeToNext is clock time until the next scheduled completion.
func (d *SimClockCSBQCVED) TimeToNext() (float64, bool) {
	d.simMu.Lock()
	defer d.simMu.Unlock()
	best, ok := 0.0, false
	for _, s := range d.pending {
		if !ok || s.at < best {
			best, ok = s.at, true
		}
	}
	return best - d.now, ok
}

// PriorCb is the CS gate as a verdict: false while an accepted CSWait is
// not yet waiting; it never blocks. Once open, CSReleases dispatch threaded.
func (d *SimClockCSBQCVED) PriorCb(bb *Blackboard) bool {
	handoff("gate")
	ids := d.DispatchCSWaits(bb)
	s := Volatile(bb)
	d.simMu.Lock()
	for _, id := range ids {
		d.csOutstanding[id] = true
	}
	var check []string
	for id := range d.csOutstanding {
		check = append(check, id)
	}
	d.simMu.Unlock()
	open := true
	for _, id := range check {
		if s.Outstanding([]string{id}) {
			open = false
		} else {
			d.simMu.Lock()
			delete(d.csOutstanding, id)
			d.simMu.Unlock()
		}
	}
	if !open {
		return false
	}
	releases := bb.MustGet(d.QueueName).(*BlackboardQueue).TakeIf(func(it Item) bool {
		return len(it) > 0 && it[0] == "CSRelease"
	})
	for _, r := range releases {
		d.BlackboardQueueCVED.DoDispatch(bb, r)
	}
	return true
}

// Idle only when nothing is queued and nothing is scheduled.
func (d *SimClockCSBQCVED) Idle(bb *Blackboard) bool {
	return bb.MustGet(d.QueueName).(*BlackboardQueue).Len() == 0 && !d.HasPending()
}

// AfterDrain fires one completion per cycle; gated with nothing
// scheduled, it waits (briefly) for a CSWait to register.
func (d *SimClockCSBQCVED) AfterDrain(bb *Blackboard, gateOpen bool) {
	if d.HasPending() {
		d.AdvanceOne()
	} else if !gateOpen {
		cv := Volatile(bb).CsCv
		cv.WaitTimeout(cv.Generation(), 100*time.Millisecond)
	}
}
