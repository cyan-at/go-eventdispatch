package eventdispatch

import (
	"sync"
	"time"
)

// RecordingsKey is the blackboard key of the recordings field (spec
// recording.md#blackboard-keys).
const RecordingsKey = "recordings"

// Preempted is the outcome of a preempted event's record.
const Preempted = "PREEMPTED"

// Record is a record (spec schemas/record.schema.json): field name to
// value, as the reference's dict.
type Record = map[string]any

// RecordingLog is the recordings field: a buffer with exactly one
// consumer. Safe for concurrent use.
type RecordingLog struct {
	mu      sync.Mutex
	records []Record
	arrived *Condition
}

// NewRecordingLog returns an empty log.
func NewRecordingLog() *RecordingLog { return &RecordingLog{arrived: NewCondition()} }

// Append buffers a record.
func (l *RecordingLog) Append(r Record) {
	l.mu.Lock()
	l.records = append(l.records, r)
	l.mu.Unlock()
	l.arrived.NotifyAll()
}

// Take blocks until a record is buffered (or timeout passes; no timeout
// if timeout <= 0), then takes everything buffered.
func (l *RecordingLog) Take(timeout time.Duration) []Record {
	seen := l.arrived.Generation()
	if l.Pending() == 0 {
		if timeout > 0 {
			l.arrived.WaitTimeout(seen, timeout)
		} else {
			l.arrived.Wait(seen)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.records
	l.records = nil
	return out
}

// Pending is the number of records buffered now.
func (l *RecordingLog) Pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.records)
}

// Snapshot copies everything buffered; it does not consume.
func (l *RecordingLog) Snapshot() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Record(nil), l.records...)
}

// RecordingEvent is an event that opts in to recording (spec
// recording.md): the reference's RecordingEvent. Embed
// RecordingEventBase and implement RunOutcome; Dispatch (the quote, on
// the sim clock) and OnPreempt are optional. Its type should use
// RecordingDeserialize, which accepts an item with no tokens.
type RecordingEvent interface {
	Event
	Clocked() *ClockedEvent
	Recording() *RecordingEventBase
	RunOutcome(ed Dispatcher, args []any) (any, error)
	OnPreempt(ed Dispatcher) map[string]any
}

// RecordingEventBase is what a RecordingEvent embeds.
type RecordingEventBase struct {
	ClockedEvent

	// Set and read on the event's goroutine (and the dispatch's, after
	// it): no lock needed, so the base copies freely.
	wake           bool
	actualDuration *float64
	outcome        any
	preempt        *preemptSignal
}

type preemptSignal struct {
	ch   chan struct{}
	once sync.Once
}

// NewRecordingEventBase is the reference's RecordingEvent(event_id, blackboard).
func NewRecordingEventBase(eventID int, bb *Blackboard) RecordingEventBase {
	return RecordingEventBase{ClockedEvent: NewClockedEvent(eventID, bb), wake: true, preempt: &preemptSignal{ch: make(chan struct{})}}
}

// Recording returns the embedded RecordingEventBase.
func (e *RecordingEventBase) Recording() *RecordingEventBase { return e }

// Dispatch keeps the arguments and quotes nothing (wall clock only).
// Override it to quote a duration on the sim clock.
func (e *RecordingEventBase) Dispatch(Dispatcher, []any) (any, error) { return nil, nil }

// Finish is never called: a dispatch that does not record runs the
// event's RunOutcome in its place (the reference's RecordingEvent.finish).
func (e *RecordingEventBase) Finish(Dispatcher, []any) error { return nil }

// OnPreempt is called when preempted; it may SetWake; it may return
// notes. It must not change world state.
func (e *RecordingEventBase) OnPreempt(Dispatcher) map[string]any { return nil }

// Wake reports whether the record requests the consumer's attention.
func (e *RecordingEventBase) Wake() bool {
	return e.wake
}

// SetWake sets Wake.
func (e *RecordingEventBase) SetWake(w bool) {
	e.wake = w
}

// ActualDuration is set when the outcome consumed less than quoted.
func (e *RecordingEventBase) ActualDuration() (float64, bool) {
	if e.actualDuration == nil {
		return 0, false
	}
	return *e.actualDuration, true
}

// SetActualDuration sets ActualDuration (sim clock settling).
func (e *RecordingEventBase) SetActualDuration(d float64) {
	e.actualDuration = &d
}

// PreemptRequested reports whether the dispatch has asked the event to stop.
func (e *RecordingEventBase) PreemptRequested() bool {
	select {
	case <-e.preempt.ch:
		return true
	default:
		return false
	}
}

// PreemptChan is closed once the dispatch asks the event to stop.
func (e *RecordingEventBase) PreemptChan() <-chan struct{} { return e.preempt.ch }

// WaitPreempt blocks until a preempt is requested (true) or timeout
// passes (false); no timeout if timeout <= 0.
func (e *RecordingEventBase) WaitPreempt(timeout time.Duration) bool {
	if timeout <= 0 {
		<-e.preempt.ch
		return true
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-e.preempt.ch:
		return true
	case <-t.C:
		return false
	}
}

func (e *RecordingEventBase) requestPreempt() { e.preempt.once.Do(func() { close(e.preempt.ch) }) }

// RecordingDeserialize is the recording deserialize: it allows zero tokens.
func RecordingDeserialize(ed Dispatcher, bb *Blackboard, tokens []any) (Deserialized, error) {
	return Deserialized{EventID: ed.ReserveEventID(), Blackboard: bb, Args: tokens}, nil
}

// NewRecordingEventType returns an EventType with RecordingDeserialize.
func NewRecordingEventType(newEvent func(eventID int, bb *Blackboard) Event) *EventType {
	return &EventType{New: newEvent, Deserialize: RecordingDeserialize}
}

// finishRecording is a recording event's finish on a dispatch that does
// not record: it runs the outcome (the reference's RecordingEvent.finish).
func finishRecording(ed Dispatcher, ev RecordingEvent, args []any) error {
	_, err := ev.RunOutcome(ed, args)
	return err
}

// RecordingClock is what each clock's recording dispatch provides to
// RecordingMixin.
type RecordingClock interface {
	ClockNow() float64
	OutcomeOf(ev RecordingEvent, args []any) (any, error)
	ClockFields(ev RecordingEvent) map[string]any
	WasPreempted(ev RecordingEvent) bool
	Settle(ev RecordingEvent)
}

// RecordingMixin is the reference's RecordingMixin: it writes a record
// when a recording event completes, on any clock. Go has no mixins, so
// it is a struct each recording dispatch embeds, calling its clock's
// hooks through RecordingClock.
type RecordingMixin struct {
	clock RecordingClock
	bb    *Blackboard
	ed    *EventDispatch
}

func (m *RecordingMixin) initRecording(bb *Blackboard, ed *EventDispatch, clock RecordingClock) {
	m.bb, m.ed, m.clock = bb, ed, clock
	bb.GetOrSet(RecordingsKey, func() any { return NewRecordingLog() })
}

// Recordings is `blackboard["recordings"]`.
func (m *RecordingMixin) Recordings() *RecordingLog {
	return m.bb.MustGet(RecordingsKey).(*RecordingLog)
}

// Record writes a record of ev's outcome; fields are added last.
func (m *RecordingMixin) Record(ev RecordingEvent, args []any, outcome any, fields map[string]any) Record {
	c := ev.Clocked()
	r := Record{
		"event_id": ev.GetID(),
		"event":    EventName(ev),
		"args":     append([]any{}, args...),
		"t":        m.clock.ClockNow(),
		"wake":     ev.Recording().Wake(),
		"outcome":  outcome,
	}
	if s, ok := c.StartedAt(); ok {
		r["started_at"] = s
	} else {
		r["started_at"] = nil
	}
	for k, v := range m.clock.ClockFields(ev) {
		r[k] = v
	}
	if a, ok := ev.Recording().ActualDuration(); ok {
		r["actual_duration"] = a
	}
	for k, v := range fields {
		r[k] = v
	}
	m.Recordings().Append(r)
	return r
}

// RecordPreempted writes ev's PREEMPTED record.
func (m *RecordingMixin) RecordPreempted(ev RecordingEvent, args []any, fields map[string]any) Record {
	f := map[string]any{}
	if notes := ev.OnPreempt(m.ed.Self()); len(notes) > 0 {
		f["notes"] = notes
	}
	if s, ok := ev.Clocked().StartedAt(); ok {
		el := m.clock.ClockNow() - s
		f["elapsed"] = el
		if q, ok := ev.Clocked().QuotedDuration(); ok && q != 0 {
			f["progress"] = el / q
		}
	} else {
		f["elapsed"] = nil
	}
	for k, v := range fields {
		f[k] = v
	}
	return m.Record(ev, args, Preempted, f)
}

// DispatchFinish is the reference's RecordingMixin.dispatch_finish: a
// recording event's outcome (or PREEMPTED) is recorded, and the clock
// settled; any other event finishes as usual (base).
func (m *RecordingMixin) dispatchFinish(ev Event, args []any, base func(Event, []any)) {
	re, ok := ev.(RecordingEvent)
	if !ok {
		base(ev, args)
		return
	}
	defer func() {
		m.ed.UnregisterLive(ev.GetID())
		m.ed.Self().ReleaseEventID(ev.GetID())
	}()
	if ev.Base().DispatchFailed() {
		m.clock.WasPreempted(re) // forget it as live
		return
	}
	var outcome any
	if err := m.ed.Guard("run_outcome", ev, func() error { var e error; outcome, e = m.clock.OutcomeOf(re, args); return e }); err != nil {
		m.clock.WasPreempted(re)
		return
	}
	if m.clock.WasPreempted(re) {
		m.RecordPreempted(re, args, map[string]any{"partial_outcome": outcome})
	} else {
		m.Record(re, args, outcome, nil)
		m.clock.Settle(re)
	}
}

// SimClockRecordingDispatch is recording on the sim clock: the
// reference's SimClockRecordingDispatch(blackboard, name). A recording
// event's RunOutcome runs at completion time; its record carries the quote.
type SimClockRecordingDispatch struct {
	SimClockCSBQCVED
	RecordingMixin
}

// NewSimClockRecordingDispatch is the reference's SimClockRecordingDispatch(blackboard, name).
func NewSimClockRecordingDispatch(bb *Blackboard, name string) *SimClockRecordingDispatch {
	d := &SimClockRecordingDispatch{}
	d.initSim(bb, name)
	d.initRecording(bb, &d.EventDispatch, d)
	d.Bind(d)
	return d
}

// ClockNow is the sim clock.
func (d *SimClockRecordingDispatch) ClockNow() float64 { return d.Now() }

// OutcomeOf runs the event's outcome, at completion time.
func (d *SimClockRecordingDispatch) OutcomeOf(ev RecordingEvent, args []any) (any, error) {
	return ev.RunOutcome(d.Self(), args)
}

// ClockFields adds the quote as "duration".
func (d *SimClockRecordingDispatch) ClockFields(ev RecordingEvent) map[string]any {
	q, _ := ev.Clocked().QuotedDuration()
	return map[string]any{"duration": q}
}

// WasPreempted: on the sim clock a cancelled event never completes.
func (d *SimClockRecordingDispatch) WasPreempted(RecordingEvent) bool { return false }

// DispatchFinish records a recording event's completion.
func (d *SimClockRecordingDispatch) DispatchFinish(ev Event, args []any) {
	d.dispatchFinish(ev, args, d.SimClockCSBQCVED.DispatchFinish)
}

// Settle moves the clock back to started_at + actual_duration (spec recording.md#settling).
func (d *SimClockRecordingDispatch) Settle(ev RecordingEvent) {
	actual, ok := ev.Recording().ActualDuration()
	started, ok2 := ev.Clocked().StartedAt()
	if !ok || !ok2 {
		return
	}
	settled := started + actual
	now := d.Now()
	if settled >= now {
		return // at or beyond the quote: recorded, never settled
	}
	if d.simHooks.EngineAttached() {
		d.Log.Error("eventdispatch: cannot settle the clock: StepWorld steps an engine, which has already stepped to the quote",
			"dispatch", d.EdID, "event", EventName(ev), "id", ev.GetID(), "from", now, "to", settled)
		return
	}
	if next, ok := d.TimeToNext(); ok && now+next < settled {
		return
	}
	d.SetNow(settled)
}

// Cancel removes a scheduled completion; a recording event's PREEMPTED
// record is written now.
func (d *SimClockRecordingDispatch) Cancel(eventID int) bool {
	ev, args, ok := d.TakePending(eventID)
	if !ok {
		return false
	}
	if re, ok := ev.(RecordingEvent); ok {
		d.RecordPreempted(re, args, nil)
	}
	return true
}

// WallClockRecordingDispatch is recording on the wall clock: the
// reference's WallClockRecordingDispatch(blackboard, name). A recording
// event's Dispatch runs first (its quote is ignored), then RunOutcome;
// the record is written when it returns. Now is monotonic seconds.
type WallClockRecordingDispatch struct {
	CSBQCVED
	RecordingMixin

	origin    time.Time
	wallMu    sync.Mutex
	live      map[int]RecordingEvent
	cancelled map[int]bool
}

// NewWallClockRecordingDispatch is the reference's WallClockRecordingDispatch(blackboard, name).
func NewWallClockRecordingDispatch(bb *Blackboard, name string) *WallClockRecordingDispatch {
	d := &WallClockRecordingDispatch{origin: time.Now(), live: map[int]RecordingEvent{}, cancelled: map[int]bool{}}
	d.initCS(bb, name)
	d.initRecording(bb, &d.EventDispatch, d)
	d.Bind(d)
	return d
}

// Now is monotonic seconds.
func (d *WallClockRecordingDispatch) Now() float64 { return time.Since(d.origin).Seconds() }

// ClockNow is Now.
func (d *WallClockRecordingDispatch) ClockNow() float64 { return d.Now() }

// Dispatch runs a recording event's Dispatch and then RunOutcome on its
// own goroutine; any other event dispatches as usual.
func (d *WallClockRecordingDispatch) Dispatch(ev Event, args []any) error {
	re, ok := ev.(RecordingEvent)
	if !ok {
		return d.CSBQCVED.Dispatch(ev, args)
	}
	if !d.Switch() {
		return ErrSwitchOff
	}
	b := ev.Base()
	b.setDispatch(d.Self())
	re.Clocked().stamp(d.Now(), nil)
	id := ev.GetID()
	d.wallMu.Lock()
	d.live[id] = re
	d.wallMu.Unlock()
	d.RegisterLive(id)
	go func() {
		handoff("dispatch")
		b.dispatchFailed = false
		err := d.Guard("run_outcome", ev, func() error {
			if _, e := ev.Dispatch(d.Self(), args); e != nil { // keeps the arguments; the quote is ignored
				return e
			}
			out, e := re.RunOutcome(d.Self(), args)
			re.Recording().outcome = out
			return e
		})
		if err != nil {
			b.dispatchFailed = true
		}
		handoff("finish")
		d.Self().DispatchFinish(ev, args)
	}()
	return nil
}

// DispatchFinish records a recording event's completion.
func (d *WallClockRecordingDispatch) DispatchFinish(ev Event, args []any) {
	d.dispatchFinish(ev, args, d.CSBQCVED.DispatchFinish)
}

// OutcomeOf is the outcome RunOutcome produced.
func (d *WallClockRecordingDispatch) OutcomeOf(ev RecordingEvent, _ []any) (any, error) {
	return ev.Recording().outcome, nil
}

// ClockFields adds nothing on the wall clock.
func (d *WallClockRecordingDispatch) ClockFields(RecordingEvent) map[string]any { return nil }

// WasPreempted forgets ev as live, and reports whether it was cancelled.
func (d *WallClockRecordingDispatch) WasPreempted(ev RecordingEvent) bool {
	d.wallMu.Lock()
	defer d.wallMu.Unlock()
	id := ev.GetID()
	delete(d.live, id)
	c := d.cancelled[id]
	delete(d.cancelled, id)
	return c
}

// Settle does nothing on the wall clock.
func (d *WallClockRecordingDispatch) Settle(RecordingEvent) {}

// Cancel asks a running recording event to stop; its PREEMPTED record
// is written when it returns.
func (d *WallClockRecordingDispatch) Cancel(eventID int) bool {
	d.wallMu.Lock()
	ev, ok := d.live[eventID]
	if ok {
		d.cancelled[eventID] = true
	}
	d.wallMu.Unlock()
	if !ok {
		return false
	}
	ev.Recording().requestPreempt()
	return true
}

// RunningRecordings lists the recording events running now.
func (d *WallClockRecordingDispatch) RunningRecordings() []int {
	d.wallMu.Lock()
	defer d.wallMu.Unlock()
	ids := make([]int, 0, len(d.live))
	for id := range d.live {
		ids = append(ids, id)
	}
	return ids
}
