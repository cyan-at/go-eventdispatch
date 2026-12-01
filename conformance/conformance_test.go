// Package conformance runs the eventdispatch-spec conformance scenarios
// (spec/conformance) against this implementation.
//
//	go test ./conformance/
//	go test ./conformance/ -race -count=20
//	go test ./conformance/ -stress=20 -seed=1 -maxdelay=5ms
//
// The spec is a git submodule at ../spec; without it the tests skip.
// Implemented profiles: queue, cs, sim, recording.
package conformance

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	ed "github.com/pontlabsai/go-eventdispatch"
)

var (
	specDir  = flag.String("spec", "../spec", "eventdispatch-spec checkout")
	stress   = flag.Int("stress", 0, "run every scenario N times with random delays at every hand-off")
	seed     = flag.Uint64("seed", 1, "stress seed")
	maxDelay = flag.Duration("maxdelay", 5*time.Millisecond, "largest stress delay")
)

var implemented = map[string]bool{"queue": true, "cs": true, "sim": true, "recording": true}

const (
	pollEvery    = 10 * time.Millisecond
	settlePolls  = 15
	settleLimit  = 5 * time.Second
	releasedWait = 200 * time.Millisecond
	waitingWait  = 50 * time.Millisecond
)

// ---------------------------------------------------------------------
// stress jitter
// ---------------------------------------------------------------------

var jit struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func jitter() {
	if *stress == 0 {
		return
	}
	jit.mu.Lock()
	d := time.Duration(jit.rng.Int64N(int64(*maxDelay) + 1))
	jit.mu.Unlock()
	time.Sleep(d)
}

func reseed(id string, rep int) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d:%s:%d", *seed, id, rep)
	jit.mu.Lock()
	jit.rng = rand.New(rand.NewPCG(*seed, h.Sum64()))
	jit.mu.Unlock()
}

func TestMain(m *testing.M) {
	flag.Parse()
	if *stress > 0 {
		jit.rng = rand.New(rand.NewPCG(*seed, 0))
		ed.SetHandoffHook(func(string) { jitter() })
	}
	os.Exit(m.Run())
}

// ---------------------------------------------------------------------
// fixtures (spec conformance/fixtures.md): event types on the blackboard,
// tracing into the world kept under bb["fx_world"]
// ---------------------------------------------------------------------

type world struct {
	mu      sync.Mutex
	trace   []any
	latchMu sync.Mutex
	latches map[string]chan struct{}
}

func (w *world) add(entry ...any) {
	w.mu.Lock()
	w.trace = append(w.trace, entry)
	w.mu.Unlock()
}

func (w *world) snapshot() []any {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]any(nil), w.trace...)
}

func (w *world) latch(key string) chan struct{} {
	w.latchMu.Lock()
	defer w.latchMu.Unlock()
	ch, ok := w.latches[key]
	if !ok {
		ch = make(chan struct{})
		w.latches[key] = ch
	}
	return ch
}

func (w *world) open(key string) {
	ch := w.latch(key)
	w.latchMu.Lock()
	defer w.latchMu.Unlock()
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func (w *world) openAll() {
	w.latchMu.Lock()
	keys := make([]string, 0, len(w.latches))
	for k := range w.latches {
		keys = append(keys, k)
	}
	w.latchMu.Unlock()
	for _, k := range keys {
		w.open(k)
	}
}

func worldOf(bb *ed.Blackboard) *world { return bb.MustGet("fx_world").(*world) }

func items(v []any) []ed.Item {
	out := make([]ed.Item, 0, len(v))
	for _, x := range v {
		if it, ok := x.([]any); ok {
			out = append(out, ed.Item(it))
		}
	}
	return out
}

func now(d ed.Dispatcher) float64 { return d.(ed.Clocked).Now() }

// fx is a plain fixture: CommonEvent with its dispatch and finish as funcs.
type fx struct {
	ed.CommonEvent
	dispatch func(ev *fx, d ed.Dispatcher, args []any) error
	finish   func(ev *fx, d ed.Dispatcher, args []any) error
}

func (f *fx) w() *world { return worldOf(f.Blackboard) }

func (f *fx) Dispatch(d ed.Dispatcher, args []any) (any, error) {
	jitter()
	if f.dispatch == nil {
		return nil, nil
	}
	return nil, f.dispatch(f, d, args)
}

func (f *fx) Finish(d ed.Dispatcher, args []any) error {
	jitter()
	if f.finish == nil {
		return nil
	}
	return f.finish(f, d, args)
}

func fxType(dispatch, finish func(ev *fx, d ed.Dispatcher, args []any) error) *ed.EventType {
	return ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &fx{CommonEvent: ed.NewCommonEvent(id, bb), dispatch: dispatch, finish: finish}
	})
}

// fxSim is a sim fixture: it quotes args[1] synchronously (no delay).
type fxSim struct {
	ed.SimEvent
	finish func(ev *fxSim, d ed.Dispatcher, args []any) error
}

func (f *fxSim) Dispatch(_ ed.Dispatcher, args []any) (any, error) { return args[1], nil }

func (f *fxSim) Finish(d ed.Dispatcher, args []any) error {
	jitter()
	return f.finish(f, d, args)
}

func fxSimType(finish func(ev *fxSim, d ed.Dispatcher, args []any) error) *ed.EventType {
	return ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &fxSim{SimEvent: ed.NewSimEvent(id, bb), finish: finish}
	})
}

type FxRec struct{ ed.RecordingEventBase }

func (*FxRec) Dispatch(_ ed.Dispatcher, args []any) (any, error) { return args[1], nil }
func (e *FxRec) RunOutcome(_ ed.Dispatcher, args []any) (any, error) {
	jitter()
	e.SetWake(args[3].(bool))
	if len(args) > 4 && args[4] != nil {
		e.SetActualDuration(args[4].(float64))
	}
	return args[2], nil
}

type FxRecPing struct{ ed.RecordingEventBase }

func (*FxRecPing) Dispatch(ed.Dispatcher, []any) (any, error) { return 1.0, nil }
func (*FxRecPing) RunOutcome(ed.Dispatcher, []any) (any, error) {
	jitter()
	return "PONG", nil
}

type FxRecFail struct{ ed.RecordingEventBase }

func (*FxRecFail) Dispatch(_ ed.Dispatcher, args []any) (any, error) { return args[1], nil }
func (*FxRecFail) RunOutcome(ed.Dispatcher, []any) (any, error) {
	jitter()
	return nil, errors.New("FxRecFail: run_outcome error (expected)")
}

type FxRecWall struct{ ed.RecordingEventBase }

func (e *FxRecWall) RunOutcome(_ ed.Dispatcher, args []any) (any, error) {
	jitter()
	e.SetWake(args[2].(bool))
	return args[1], nil
}

type FxRecWallWait struct{ ed.RecordingEventBase }

func (e *FxRecWallWait) RunOutcome(_ ed.Dispatcher, args []any) (any, error) {
	worldOf(e.Blackboard).add("dispatch", args[0])
	e.WaitPreempt(0) // no timeout: ends only by cancel
	jitter()
	return "STOPPED", nil
}

func (e *FxRecWallWait) OnPreempt(ed.Dispatcher) map[string]any {
	e.SetWake(false)
	return map[string]any{"note": "stopped"}
}

func recType[T any, P interface {
	*T
	ed.Event
}](set func(P, ed.RecordingEventBase)) *ed.EventType {
	return ed.NewRecordingEventType(func(id int, bb *ed.Blackboard) ed.Event {
		p := P(new(T))
		set(p, ed.NewRecordingEventBase(id, bb))
		return p
	})
}

func newBlackboard() *ed.Blackboard {
	bb := ed.NewBlackboard()
	bb.Set("fx_world", &world{latches: map[string]chan struct{}{}})
	traceD := func(ev *fx, _ ed.Dispatcher, args []any) error { ev.w().add("dispatch", args[0]); return nil }
	traceF := func(ev *fx, _ ed.Dispatcher, args []any) error { ev.w().add("finish", args[0]); return nil }
	bb.Set("FxLog", fxType(traceD, traceF))
	bb.Set("FxThen", fxType(traceD, func(ev *fx, d ed.Dispatcher, args []any) error {
		ev.w().add("finish", args[0])
		return ed.Enqueue(d, items(args[1:])...)
	}))
	bb.Set("FxId", fxType(nil, func(ev *fx, _ ed.Dispatcher, args []any) error {
		ev.w().add("id", args[0], ev.GetID())
		return nil
	}))
	bb.Set("FxFail", fxType(func(ev *fx, _ ed.Dispatcher, args []any) error {
		ev.w().add("dispatch", args[0])
		return errors.New("FxFail: dispatch error (expected)")
	}, traceF))
	bb.Set("FxLatch", fxType(func(ev *fx, _ ed.Dispatcher, args []any) error {
		ev.w().add("dispatch", args[0])
		<-ev.w().latch(fmt.Sprint(args[1]))
		return nil
	}, traceF))
	bb.Set("FxSwitchOff", fxType(func(ev *fx, d ed.Dispatcher, args []any) error {
		ev.w().add("dispatch", args[0])
		d.Core().SetSwitch(false)
		return nil
	}, traceF))
	bb.Set("FxFinishFail", fxType(traceD, func(ev *fx, d ed.Dispatcher, args []any) error {
		_ = ed.Enqueue(d, items(args[1:])...)
		ev.w().add("finish", args[0])
		return errors.New("FxFinishFail: finish error (expected)")
	}))
	bb.Set("FxSim", fxSimType(func(ev *fxSim, d ed.Dispatcher, args []any) error {
		worldOf(ev.Blackboard).add("finish", args[0], now(d))
		return ed.Enqueue(d, items(args[2:])...)
	}))
	bb.Set("FxSimCancel", fxSimType(func(ev *fxSim, d ed.Dispatcher, args []any) error {
		worldOf(ev.Blackboard).add("finish", args[0], now(d))
		d.(ed.SimHooks).Cancel(int(args[2].(float64)))
		return nil
	}))
	bb.Set("FxSimFinishFail", fxSimType(func(ev *fxSim, d ed.Dispatcher, args []any) error {
		worldOf(ev.Blackboard).add("finish", args[0], now(d))
		return errors.New("FxSimFinishFail: finish error (expected)")
	}))
	bb.Set("FxRec", recType(func(p *FxRec, b ed.RecordingEventBase) { p.RecordingEventBase = b }))
	bb.Set("FxRecPing", recType(func(p *FxRecPing, b ed.RecordingEventBase) { p.RecordingEventBase = b }))
	bb.Set("FxRecFail", recType(func(p *FxRecFail, b ed.RecordingEventBase) { p.RecordingEventBase = b }))
	bb.Set("FxRecWall", recType(func(p *FxRecWall, b ed.RecordingEventBase) { p.RecordingEventBase = b }))
	bb.Set("FxRecWallWait", recType(func(p *FxRecWallWait, b ed.RecordingEventBase) { p.RecordingEventBase = b }))
	bb.Set("CSWait", ed.CSWaitType)
	bb.Set("CSRelease", ed.CSReleaseType)
	return bb
}

// ---------------------------------------------------------------------
// branches of trunk levels (fixtures.md#branches)
// ---------------------------------------------------------------------

type queueGateOnce struct {
	*ed.BlackboardQueueCVED
	closedOnce bool
}

func (d *queueGateOnce) PriorCb(bb *ed.Blackboard) bool {
	if !d.closedOnce {
		d.closedOnce = true
		return false
	}
	return d.BlackboardQueueCVED.PriorCb(bb)
}

func (d *queueGateOnce) PostCb(bb *ed.Blackboard) { worldOf(bb).add("post_cb") }

func (d *queueGateOnce) AfterDrain(bb *ed.Blackboard, gateOpen bool) {
	worldOf(bb).add("after_drain", gateOpen)
}

type queueRouted struct{ *ed.BlackboardQueueCVED }

func (d *queueRouted) DoDispatch(bb *ed.Blackboard, item ed.Item) bool {
	if len(item) > 0 && item[0] == "FxAlias" {
		item = append(ed.Item{"FxLog"}, item[1:]...)
	}
	return d.BlackboardQueueCVED.DoDispatch(bb, item)
}

type csTraced struct{ *ed.CSBQCVED }

func (d *csTraced) PriorCb(bb *ed.Blackboard) bool {
	worldOf(bb).add("prior_cb")
	return d.CSBQCVED.PriorCb(bb)
}

type simStepped struct{ *ed.SimClockCSBQCVED }

func (d *simStepped) StepWorld(from, to float64) { worldOf(d.BB).add("step", from, to) }

// trunk is what the harness drives: any queue level or below.
type trunk interface {
	ed.QueueHooks
}

func makeDispatch(kind string, bb *ed.Blackboard) (trunk, error) {
	var d trunk
	switch kind {
	case "queue":
		d = ed.NewBlackboardQueueCVED(bb, "fx")
	case "cs":
		d = ed.NewCSBQCVED(bb, "fx")
	case "sim":
		d = ed.NewSimClockCSBQCVED(bb, "fx")
	case "sim-recording":
		d = ed.NewSimClockRecordingDispatch(bb, "fx")
	case "wall-recording":
		d = ed.NewWallClockRecordingDispatch(bb, "fx")
	case "queue-gate-once":
		b := &queueGateOnce{BlackboardQueueCVED: ed.NewBlackboardQueueCVED(bb, "fx")}
		b.Bind(b)
		d = b
	case "queue-routed":
		b := &queueRouted{ed.NewBlackboardQueueCVED(bb, "fx")}
		b.Bind(b)
		d = b
	case "cs-traced":
		b := &csTraced{ed.NewCSBQCVED(bb, "fx")}
		b.Bind(b)
		d = b
	case "sim-stepped":
		b := &simStepped{ed.NewSimClockCSBQCVED(bb, "fx")}
		b.Bind(b)
		d = b
	default:
		return nil, fmt.Errorf("unknown dispatch %q", kind)
	}
	d.Core().Log = ed.DiscardLogger()
	return d, nil
}

// ---------------------------------------------------------------------
// matching (conformance/README.md#expectations)
// ---------------------------------------------------------------------

// canon renders v as canonical JSON: numbers by value, map keys sorted.
func canon(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("<%v>", err)
	}
	var x any
	_ = json.Unmarshal(b, &x)
	b, _ = json.Marshal(x)
	return string(b)
}

func indexOf(trace []any, entry any) int {
	want := canon(entry)
	for i, x := range trace {
		if canon(x) == want {
			return i
		}
	}
	return -1
}

func checkTrace(trace []any, exp map[string]any) error {
	if eq, ok := exp["equals"]; ok && canon(trace) != canon(eq) {
		return fmt.Errorf("trace != expected\n  got:  %s\n  want: %s", canon(trace), canon(eq))
	}
	if c, ok := exp["contains"].([]any); ok {
		for _, e := range c {
			if indexOf(trace, e) < 0 {
				return fmt.Errorf("trace missing %s (trace: %s)", canon(e), canon(trace))
			}
		}
	}
	if a, ok := exp["absent"].([]any); ok {
		for _, e := range a {
			if indexOf(trace, e) >= 0 {
				return fmt.Errorf("trace has %s (trace: %s)", canon(e), canon(trace))
			}
		}
	}
	if o, ok := exp["order"].([]any); ok {
		for _, pair := range o {
			p := pair.([]any)
			ia, ib := indexOf(trace, p[0]), indexOf(trace, p[1])
			if ia < 0 || ib < 0 || ia >= ib {
				return fmt.Errorf("order %s < %s violated (trace: %s)", canon(p[0]), canon(p[1]), canon(trace))
			}
		}
	}
	if n, ok := exp["length"].(float64); ok && len(trace) != int(n) {
		return fmt.Errorf("trace length %d != %d (trace: %s)", len(trace), int(n), canon(trace))
	}
	return nil
}

func checkRecords(records []ed.Record, exp map[string]any) error {
	want, _ := exp["equals"].([]any)
	if len(records) != len(want) {
		return fmt.Errorf("%d records, want %d: %s", len(records), len(want), canon(records))
	}
	for i, w := range want {
		r := records[i]
		for k, v := range w.(map[string]any) {
			switch k {
			case "$present":
				for _, f := range v.([]any) {
					if _, ok := r[f.(string)]; !ok {
						return fmt.Errorf("record %d lacks %v: %s", i, f, canon(r))
					}
				}
			case "$absent":
				for _, f := range v.([]any) {
					if _, ok := r[f.(string)]; ok {
						return fmt.Errorf("record %d has %v: %s", i, f, canon(r))
					}
				}
			default:
				if canon(r[k]) != canon(v) {
					return fmt.Errorf("record %d %s = %s, want %s: %s", i, k, canon(r[k]), canon(v), canon(r))
				}
			}
		}
	}
	return nil
}

// ---------------------------------------------------------------------
// dispatch scenarios
// ---------------------------------------------------------------------

type scenario map[string]any

func settleOn(signature func() string, queueLen func() int) error {
	deadline := time.Now().Add(settleLimit)
	last, stable := "", 0
	for time.Now().Before(deadline) {
		sig := signature()
		if sig == last {
			stable++
		} else {
			stable = 0
		}
		last = sig
		if stable >= settlePolls && queueLen() == 0 {
			return nil
		}
		time.Sleep(pollEvery)
	}
	return fmt.Errorf("did not settle: queue, trace, records, live, scheduled = %s", last)
}

type harness struct {
	sc scenario
	bb *ed.Blackboard
	d  trunk
	w  *world
}

func newHarness(sc scenario) (*harness, error) {
	bb := newBlackboard()
	d, err := makeDispatch(sc["dispatch"].(string), bb)
	if err != nil {
		return nil, err
	}
	return &harness{sc: sc, bb: bb, d: d, w: worldOf(bb)}, nil
}

func (h *harness) records() []ed.Record {
	if l, ok := h.bb.MustGet(ed.RecordingsKey).(*ed.RecordingLog); ok {
		return l.Snapshot()
	}
	return nil
}

func (h *harness) scheduled() int {
	if s, ok := h.d.(ed.SimHooks); ok {
		return s.SimLevel().ScheduledEvents()
	}
	return 0
}

func (h *harness) signature() string {
	q := h.d.QueueLevel()
	return fmt.Sprint(q.QueueLen(), len(h.w.snapshot()), len(h.records()), q.LiveEvents(), h.scheduled())
}

func (h *harness) clear(key string) {
	if cs, ok := h.d.(interface {
		ClearCSWaits(*ed.Blackboard, string)
	}); ok {
		cs.ClearCSWaits(h.bb, key)
	}
}

func (h *harness) cancel(id int) {
	if c, ok := h.d.(interface{ Cancel(int) bool }); ok {
		c.Cancel(id)
	}
}

func (h *harness) step(st map[string]any) error {
	jitter()
	q := h.d.QueueLevel()
	switch op := st["op"]; op {
	case "inject":
		q.Enqueue(items(st["items"].([]any))...)
	case "settle":
		return settleOn(h.signature, q.QueueLen)
	case "release_latch":
		h.w.open(fmt.Sprint(st["key"]))
	case "switch":
		q.SetSwitch(st["on"].(bool))
	case "clear_cs_waits":
		key, _ := st["key"].(string)
		h.clear(key)
	case "cancel":
		h.cancel(int(st["event_id"].(float64)))
	case "expect":
		if exp, ok := st["trace"].(map[string]any); ok {
			if err := checkTrace(h.w.snapshot(), exp); err != nil {
				return err
			}
		}
		if exp, ok := st["records"].(map[string]any); ok {
			return checkRecords(h.records(), exp)
		}
	default:
		return fmt.Errorf("unknown op %v", op)
	}
	return nil
}

func (h *harness) run() (err error) {
	q := h.d.QueueLevel()
	q.Start()
	defer func() {
		h.w.openAll()
		h.clear("")
		if wall, ok := h.d.(*ed.WallClockRecordingDispatch); ok {
			for _, id := range wall.RunningRecordings() {
				wall.Cancel(id)
			}
		}
		q.Stop()
		select {
		case <-q.Done():
		case <-time.After(2 * time.Second):
			if err == nil {
				err = errors.New("dispatch did not stop")
			}
		}
	}()
	for _, st := range h.sc["steps"].([]any) {
		if err := h.step(st.(map[string]any)); err != nil {
			return err
		}
	}
	return nil
}

// coreHarness: an EventDispatch with no queue; dispatch_direct calls its
// Dispatch with a constructed event (trunk.md#eventdispatch).
type coreHarness struct {
	sc scenario
	bb *ed.Blackboard
	d  *ed.EventDispatch
	w  *world
}

func (c *coreHarness) run() error {
	defer c.w.openAll()
	sig := func() string { return fmt.Sprint(0, len(c.w.snapshot()), 0, c.d.LiveEvents(), 0) }
	for _, raw := range c.sc["steps"].([]any) {
		st := raw.(map[string]any)
		jitter()
		switch op := st["op"]; op {
		case "dispatch_direct":
			it := st["item"].([]any)
			t := c.bb.MustGet(it[0].(string)).(*ed.EventType)
			ds, err := ed.DefaultDeserialize(c.d, c.bb, it[1:])
			if t.Deserialize != nil {
				ds, err = t.Deserialize(c.d, c.bb, it[1:])
			}
			if err != nil {
				return err
			}
			_ = c.d.Dispatch(t.New(ds.EventID, ds.Blackboard), ds.Args) // refused: the switch is off
		case "settle":
			if err := settleOn(sig, func() int { return 0 }); err != nil {
				return err
			}
		case "switch":
			c.d.SetSwitch(st["on"].(bool))
		case "expect":
			if exp, ok := st["trace"].(map[string]any); ok {
				if err := checkTrace(c.w.snapshot(), exp); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("unknown op %v for core", op)
		}
	}
	return nil
}

func runDispatch(sc scenario) error {
	if sc["dispatch"] == "core" {
		bb := newBlackboard()
		d := ed.NewEventDispatch(bb, "fx_dispatch")
		d.Log = ed.DiscardLogger()
		return (&coreHarness{sc: sc, bb: bb, d: d, w: worldOf(bb)}).run()
	}
	h, err := newHarness(sc)
	if err != nil {
		return err
	}
	return h.run()
}

// ---------------------------------------------------------------------
// composite semaphore unit scenarios
// ---------------------------------------------------------------------

type waiter struct {
	done   chan struct{}
	status any
}

type csHarness struct {
	sc      scenario
	cs      *ed.CompositeSemaphore
	waiters map[string]*waiter
}

func newCSHarness(sc scenario) *csHarness {
	var keys []string
	for _, k := range sc["keys"].([]any) {
		keys = append(keys, k.(string))
	}
	return &csHarness{sc: sc, cs: ed.NewCompositeSemaphore(keys), waiters: map[string]*waiter{}}
}

func (c *csHarness) op(st map[string]any) error {
	switch op := st["op"]; op {
	case "acquire":
		id := st["id"].(string)
		w := &waiter{done: make(chan struct{})}
		registered := make(chan struct{})
		errc := make(chan error, 1)
		go func() {
			status, err := c.cs.Acquire(id, func() { close(registered) })
			if err != nil {
				errc <- err
				return
			}
			w.status = status
			close(w.done)
		}()
		select {
		case <-registered:
			if st["expect_error"] == true {
				return fmt.Errorf("acquire %s should fail", id)
			}
			c.waiters[id] = w
		case err := <-errc:
			if st["expect_error"] != true {
				return fmt.Errorf("acquire %s: %v", id, err)
			}
		case <-time.After(settleLimit):
			return fmt.Errorf("acquire %s did not register", id)
		}
	case "release":
		c.cs.Release(st["key"].(string), st["status"])
	case "add_left":
		c.cs.AddLeft(st["key"].(string))
	case "clear_left":
		c.cs.ClearLeft(st["key"].(string))
	case "forget":
		delete(c.waiters, st["id"].(string)) // rights are forgotten when released
	case "repeat":
		for i := 0; i < int(st["n"].(float64)); i++ {
			for _, s := range st["steps"].([]any) {
				if err := c.op(s.(map[string]any)); err != nil {
					return err
				}
			}
		}
	case "expect":
		if rel, ok := st["released"].([]any); ok {
			for _, id := range rel {
				w := c.waiters[id.(string)]
				select {
				case <-w.done:
				case <-time.After(releasedWait):
					return fmt.Errorf("%v not released", id)
				}
				if want, ok := st["status"]; ok && canon(w.status) != canon(want) {
					return fmt.Errorf("%v status %s, want %s", id, canon(w.status), canon(want))
				}
			}
		}
		if wt, ok := st["waiting"].([]any); ok {
			for _, id := range wt {
				select {
				case <-c.waiters[id.(string)].done:
					return fmt.Errorf("%v released early", id)
				case <-time.After(waitingWait):
				}
			}
		}
	default:
		return fmt.Errorf("unknown op %v", op)
	}
	return nil
}

func (c *csHarness) run() error {
	for _, st := range c.sc["steps"].([]any) {
		if err := c.op(st.(map[string]any)); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------

func loadScenarios(t *testing.T) []scenario {
	root := filepath.Join(*specDir, "conformance", "scenarios")
	if _, err := os.Stat(root); err != nil {
		t.Skipf("no spec at %s (git submodule update --init): %v", root, err)
	}
	var out []scenario
	err := filepath.WalkDir(root, func(path string, de os.DirEntry, err error) error {
		if err != nil || de.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var sc scenario
		if err := json.Unmarshal(b, &sc); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		out = append(out, sc)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(out, func(i, j int) bool { return out[i]["id"].(string) < out[j]["id"].(string) })
	return out
}

func runOne(sc scenario) error {
	if sc["unit"] == "composite_semaphore" {
		return newCSHarness(sc).run()
	}
	return runDispatch(sc)
}

func TestConformance(t *testing.T) {
	reps := 1
	if *stress > 0 {
		reps = *stress
	}
	ran := 0
	for _, sc := range loadScenarios(t) {
		id := sc["id"].(string)
		t.Run(id, func(t *testing.T) {
			if !implemented[sc["profile"].(string)] {
				t.Skipf("profile %s not implemented", sc["profile"])
			}
			if div, ok := sc["divergences"].(map[string]any); ok {
				if _, ok := div["go-eventdispatch"]; ok {
					t.Skip("listed divergence")
				}
			}
			for rep := 0; rep < reps; rep++ {
				if *stress > 0 {
					reseed(id, rep)
				}
				if err := runOne(sc); err != nil {
					t.Fatalf("rep %d (seed %d): %v", rep, *seed, err)
				}
			}
			ran++
		})
	}
	t.Logf("ran %d scenarios x %d (spec %s)", ran, reps, ed.SpecVersion)
}
