package eventdispatch_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ed "github.com/pontlabsai/go-eventdispatch"
)

// -- helpers ------------------------------------------------------------

type logT struct {
	mu sync.Mutex
	l  []string
}

func (l *logT) add(s string) {
	l.mu.Lock()
	l.l = append(l.l, s)
	l.mu.Unlock()
}

func (l *logT) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.l...)
}

func (l *logT) has(s string) bool {
	for _, x := range l.get() {
		if x == s {
			return true
		}
	}
	return false
}

func until(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// rec traces d:<tag> and f:<tag>; onFinish may hand off.
type rec struct {
	ed.CommonEvent
	log      *logT
	onFinish func(d ed.Dispatcher, args []any) error
	fail     bool
}

func (r *rec) Dispatch(_ ed.Dispatcher, args []any) (any, error) {
	r.log.add(fmt.Sprint("d:", args[0]))
	if r.fail {
		return nil, errors.New("boom")
	}
	return nil, nil
}

func (r *rec) Finish(d ed.Dispatcher, args []any) error {
	r.log.add(fmt.Sprint("f:", args[0]))
	if r.onFinish != nil {
		return r.onFinish(d, args)
	}
	return nil
}

func recType(log *logT, fail bool, onFinish func(ed.Dispatcher, []any) error) *ed.EventType {
	return ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &rec{CommonEvent: ed.NewCommonEvent(id, bb), log: log, fail: fail, onFinish: onFinish}
	})
}

func stop(t *testing.T, q *ed.BlackboardQueueCVED) {
	t.Helper()
	q.Stop()
	select {
	case <-q.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("did not stop")
	}
}

// -- core ------------------------------------------------------------------

func TestEventDispatchPoolsIDs(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	d := ed.NewEventDispatch(bb, "core")
	if bb.MustGet("core") != ed.Dispatcher(d) {
		t.Fatal("does not register itself")
	}
	typ := recType(log, false, nil)
	a, b := d.ReserveEventID(), d.ReserveEventID()
	_ = d.Dispatch(typ.New(a, bb), []any{1})
	_ = d.Dispatch(typ.New(b, bb), []any{2})
	until(t, func() bool { return log.has("f:2") && log.has("f:1") && d.LiveEvents() == 0 })
	if a != 0 || b != 1 {
		t.Fatalf("ids %d %d", a, b)
	}
	if id := d.ReserveEventID(); id > 1 {
		t.Fatalf("released ids are not reused: %d", id)
	}
}

func TestSwitchRefuses(t *testing.T) {
	bb := ed.NewBlackboard()
	d := ed.NewEventDispatch(bb, "core")
	d.SetSwitch(false)
	if err := d.Dispatch(recType(&logT{}, false, nil).New(0, bb), []any{1}); !errors.Is(err, ed.ErrSwitchOff) {
		t.Fatalf("err = %v", err)
	}
}

// -- queue -----------------------------------------------------------------

func TestFinishEnqueuesNext(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("A", recType(log, false, func(d ed.Dispatcher, _ []any) error { return ed.Enqueue(d, ed.Item{"B", 2}) }))
	bb.Set("B", recType(log, false, nil))
	q := ed.NewBlackboardQueueCVED(bb, "t")
	q.Start()
	defer stop(t, q)
	q.Enqueue(ed.Item{"A", 1})
	until(t, func() bool { return log.has("f:2") })
	if got := fmt.Sprint(log.get()); got != "[d:1 f:1 d:2 f:2]" {
		t.Fatal(got)
	}
}

func TestProducerUsesBlackboardKeys(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("A", recType(log, false, nil))
	q := ed.NewBlackboardQueueCVED(bb, "t")
	q.Start()
	defer stop(t, q)
	bb.MustGet("t_queue").(*ed.BlackboardQueue).Add(ed.Item{"A", 1})
	bb.MustGet("t_cv").(*ed.Condition).NotifyAll()
	until(t, func() bool { return log.has("f:1") })
	if bb.MustGet("t_dispatch") != ed.Dispatcher(q) || bb.MustGet("t_hb") != true {
		t.Fatal("missing blackboard keys")
	}
}

func TestDispatchErrorSkipsFinish(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("Bad", recType(log, true, nil))
	bb.Set("Ok", recType(log, false, nil))
	q := ed.NewBlackboardQueueCVED(bb, "t")
	q.Log = ed.DiscardLogger()
	q.Start()
	defer stop(t, q)
	q.Enqueue(ed.Item{"Bad", 1}, ed.Item{"Ok", 2}, ed.Item{"Nope", 3}, ed.Item{}, ed.Item{"Ok"})
	until(t, func() bool { return log.has("f:2") && q.LiveEvents() == 0 })
	if log.has("f:1") {
		t.Fatal("finish ran after a failed dispatch")
	}
}

func TestIDsWrap(t *testing.T) {
	bb := ed.NewBlackboard()
	q := ed.NewBlackboardQueueCVED(bb, "t")
	for i := 0; i < ed.MaxEventID; i++ {
		q.ReserveEventID()
	}
	if id := q.ReserveEventID(); id != 0 {
		t.Fatalf("id after wrap = %d", id)
	}
}

func TestRunDrivenDirectly(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("A", recType(log, false, nil))
	q := ed.NewBlackboardQueueCVED(bb, "t")
	done := make(chan struct{})
	go func() { q.Run(bb, ""); close(done) }()
	q.Enqueue(ed.Item{"A", 1})
	until(t, func() bool { return log.has("f:1") })
	bb.Set("t_hb", false)
	q.Notify()
	<-done
}

// -- branches ----------------------------------------------------------------

type gated struct {
	*ed.BlackboardQueueCVED
	mu    sync.Mutex
	n     int
	seen  []bool
	route bool
}

func (g *gated) PriorCb(bb *ed.Blackboard) bool {
	g.mu.Lock()
	g.n++
	first := g.n == 1
	g.mu.Unlock()
	if first {
		return false
	}
	return g.BlackboardQueueCVED.PriorCb(bb)
}

func (g *gated) AfterDrain(_ *ed.Blackboard, open bool) {
	g.mu.Lock()
	g.seen = append(g.seen, open)
	g.mu.Unlock()
}

func (g *gated) DoDispatch(bb *ed.Blackboard, it ed.Item) bool {
	if it[0] == "Alias" {
		it = append(ed.Item{"A"}, it[1:]...)
	}
	return g.BlackboardQueueCVED.DoDispatch(bb, it)
}

func TestBranchHooksAreCalled(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("A", recType(log, false, nil))
	g := &gated{BlackboardQueueCVED: ed.NewBlackboardQueueCVED(bb, "t")}
	g.Bind(g)
	if bb.MustGet("t_dispatch") != ed.Dispatcher(g) {
		t.Fatal("Bind does not re-register the branch")
	}
	g.Start()
	defer stop(t, g.BlackboardQueueCVED)
	g.Enqueue(ed.Item{"Alias", 1})
	until(t, func() bool { return log.has("f:1") })
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.seen) < 2 || g.seen[0] || !g.seen[1] {
		t.Fatalf("afterDrain verdicts %v", g.seen)
	}
}

func TestTwoDispatchesShareABlackboard(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("A", recType(log, false, func(_ ed.Dispatcher, _ []any) error {
		bb.MustGet("two_dispatch").(ed.QueueHooks).QueueLevel().Enqueue(ed.Item{"B", 2})
		return nil
	}))
	bb.Set("B", recType(log, false, nil))
	one, two := ed.NewBlackboardQueueCVED(bb, "one"), ed.NewBlackboardQueueCVED(bb, "two")
	one.Start()
	two.Start()
	defer stop(t, one)
	defer stop(t, two)
	one.Enqueue(ed.Item{"A", 1})
	until(t, func() bool { return log.has("f:2") })
}

// -- CS ----------------------------------------------------------------------

func TestCSWaitThenRelease(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("Ok", recType(log, false, nil))
	d := ed.NewCSBQCVED(bb, "t")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	ed.SetHandoffHook(func(site string) {
		if site == "semaphore.acquire" {
			time.Sleep(50 * time.Millisecond)
		}
	})
	defer ed.SetHandoffHook(nil)
	d.Enqueue(ed.Item{"CSWait", "a", "w1", "Ok", 1}, ed.Item{"CSRelease", "a", 0, 0})
	until(t, func() bool { return log.has("f:1") })
	if _, ok := bb.MustGet("volatile").(*ed.CSState); !ok {
		t.Fatal("no CS state on the blackboard")
	}
}

func TestClearReleasesWithoutPending(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("Ok", recType(log, false, nil))
	d := ed.NewCSBQCVED(bb, "t")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	d.Enqueue(ed.Item{"CSWait", "a", "w1", "Ok", 1})
	until(t, func() bool { s, ok := d.Semaphore("a"); return ok && s.Waiting("w1") })
	d.ClearCSWaits(bb, "")
	until(t, func() bool { _, ok := d.Semaphore("a"); return d.LiveEvents() == 0 && !ok })
	time.Sleep(20 * time.Millisecond)
	if len(log.get()) != 0 {
		t.Fatal(log.get())
	}
}

// -- sim ---------------------------------------------------------------------

type simFx struct {
	ed.SimEvent
	log *logT
}

func (s *simFx) Dispatch(_ ed.Dispatcher, args []any) (any, error) { return args[1], nil }
func (s *simFx) Finish(d ed.Dispatcher, args []any) error {
	s.log.add(fmt.Sprint(args[0], "@", d.(ed.Clocked).Now()))
	var next []ed.Item
	for _, a := range args[2:] {
		next = append(next, a.([]any))
	}
	return ed.Enqueue(d, next...)
}

func simType(log *logT) *ed.EventType {
	return ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &simFx{SimEvent: ed.NewSimEvent(id, bb), log: log}
	})
}

// quiet waits for nothing queued, scheduled or live, held for 20 polls in
// a row: between taking an item off the queue and scheduling it, all
// three read zero for a moment, so one reading is not enough.
func quiet(t *testing.T, d *ed.SimClockCSBQCVED) {
	t.Helper()
	stable := 0
	until(t, func() bool {
		if d.QueueLen() == 0 && d.ScheduledEvents() == 0 && d.LiveEvents() == 0 {
			stable++
		} else {
			stable = 0
		}
		return stable >= 20
	})
}

func TestSimDeterministic(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("S", simType(log))
	d := ed.NewSimClockCSBQCVED(bb, "s")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	d.Enqueue(ed.Item{"S", "a", 3.0, []any{"S", "c", 1.0}}, ed.Item{"S", "b", 2.0, []any{"S", "d", 2.0}}, ed.Item{"S", "e", 4.0})
	quiet(t, d)
	if got := fmt.Sprint(log.get()); got != "[b@2 a@3 e@4 d@4 c@4]" { // ties fire in quote order
		t.Fatal(got)
	}
}

type engine struct {
	*ed.SimClockCSBQCVED
	mu    sync.Mutex
	steps [][2]float64
}

func (e *engine) StepWorld(from, to float64) {
	e.mu.Lock()
	e.steps = append(e.steps, [2]float64{from, to})
	e.mu.Unlock()
}
func (e *engine) EngineAttached() bool { return true }

func TestStepWorldBranch(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("S", simType(log))
	e := &engine{SimClockCSBQCVED: ed.NewSimClockCSBQCVED(bb, "s")}
	e.Bind(e)
	e.Start()
	defer stop(t, &e.BlackboardQueueCVED)
	e.Enqueue(ed.Item{"S", "a", 2.0, []any{"S", "b", 3.0}})
	quiet(t, e.SimClockCSBQCVED)
	e.mu.Lock()
	defer e.mu.Unlock()
	if fmt.Sprint(e.steps) != "[[0 2] [2 5]]" {
		t.Fatal(e.steps)
	}
}

func TestStaleCancel(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("S", simType(log))
	d := ed.NewSimClockCSBQCVED(bb, "s")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	d.Enqueue(ed.Item{"S", "a", 1.0})
	quiet(t, d)
	if d.Cancel(0) || d.Cancel(12345) {
		t.Fatal("cancelled a fired or unknown id")
	}
}

// -- recording -----------------------------------------------------------------

type Quick struct{ ed.RecordingEventBase }

func (*Quick) Dispatch(_ ed.Dispatcher, args []any) (any, error) { return args[0], nil }
func (q *Quick) RunOutcome(_ ed.Dispatcher, args []any) (any, error) {
	if len(args) > 1 {
		q.SetActualDuration(args[1].(float64))
	}
	return "DONE", nil
}

var quickType = ed.NewRecordingEventType(func(id int, bb *ed.Blackboard) ed.Event {
	return &Quick{RecordingEventBase: ed.NewRecordingEventBase(id, bb)}
})

func TestSimRecordingSettles(t *testing.T) {
	log := &logT{}
	bb := ed.NewBlackboard()
	bb.Set("Q", quickType)
	bb.Set("S", simType(log))
	d := ed.NewSimClockRecordingDispatch(bb, "s")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	d.Enqueue(ed.Item{"Q", 4.0, 1.0})
	quiet(t, &d.SimClockCSBQCVED)
	r := d.Recordings().Snapshot()
	if len(r) != 1 || r[0]["t"] != 4.0 || r[0]["event"] != "Quick" || d.Now() != 1 {
		t.Fatalf("records %v, now %v", r, d.Now())
	}
	d.Enqueue(ed.Item{"S", "next", 1.0}) // quoted at the settled clock
	quiet(t, &d.SimClockCSBQCVED)
	if fmt.Sprint(log.get()) != "[next@2]" {
		t.Fatal(log.get())
	}
}

type recEngine struct{ *ed.SimClockRecordingDispatch }

func (recEngine) StepWorld(float64, float64) {}
func (recEngine) EngineAttached() bool       { return true }

func TestSettlingRefusedWithEngine(t *testing.T) {
	bb := ed.NewBlackboard()
	bb.Set("Q", quickType)
	e := recEngine{ed.NewSimClockRecordingDispatch(bb, "s")}
	e.Bind(e)
	e.Log = ed.DiscardLogger()
	e.Start()
	defer stop(t, &e.BlackboardQueueCVED)
	e.Enqueue(ed.Item{"Q", 4.0, 1.0})
	quiet(t, &e.SimClockCSBQCVED)
	if e.Now() != 4 {
		t.Fatalf("now = %v", e.Now())
	}
}

type Slow struct{ ed.RecordingEventBase }

func (s *Slow) RunOutcome(ed.Dispatcher, []any) (any, error) {
	<-s.PreemptChan()
	return "STOPPED", nil
}

func TestWallCancel(t *testing.T) {
	bb := ed.NewBlackboard()
	bb.Set("S", ed.NewRecordingEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &Slow{RecordingEventBase: ed.NewRecordingEventBase(id, bb)}
	}))
	d := ed.NewWallClockRecordingDispatch(bb, "w")
	d.Start()
	defer stop(t, &d.BlackboardQueueCVED)
	d.Enqueue(ed.Item{"S"})
	until(t, func() bool { return len(d.RunningRecordings()) == 1 })
	if !d.Cancel(0) {
		t.Fatal("cancel")
	}
	recs := d.Recordings().Take(2 * time.Second)
	if len(recs) != 1 || recs[0]["outcome"] != ed.Preempted || recs[0]["partial_outcome"] != "STOPPED" {
		t.Fatal(recs)
	}
}

func TestRecordingEventOnPlainDispatchRunsOutcome(t *testing.T) {
	bb := ed.NewBlackboard()
	ran := make(chan struct{}, 1)
	bb.Set("P", ed.NewRecordingEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &plainRec{RecordingEventBase: ed.NewRecordingEventBase(id, bb), ran: ran}
	}))
	q := ed.NewBlackboardQueueCVED(bb, "t")
	q.Start()
	defer stop(t, q)
	q.Enqueue(ed.Item{"P"})
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("outcome never ran")
	}
}

type plainRec struct {
	ed.RecordingEventBase
	ran chan struct{}
}

func (p *plainRec) RunOutcome(ed.Dispatcher, []any) (any, error) {
	p.ran <- struct{}{}
	return "X", nil
}
