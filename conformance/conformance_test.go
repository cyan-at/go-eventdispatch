// Package conformance runs the eventdispatch-spec conformance scenarios
// (spec/conformance) against this implementation.
//
//	go test ./conformance/
//	go test ./conformance/ -race -count=20
//	go test ./conformance/ -stress=20 -seed=1 -maxdelay=5ms
//
// The spec is a git submodule at ../spec; without it the tests skip.
// Implemented profiles: base (queue, cs). Scenarios of other profiles
// are skipped.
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

var implemented = map[string]bool{"queue": true, "cs": true}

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
// fixtures (spec conformance/fixtures.md)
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

func items(v []any) []ed.Item {
	out := make([]ed.Item, 0, len(v))
	for _, x := range v {
		if it, ok := x.([]any); ok {
			out = append(out, ed.Item(it))
		}
	}
	return out
}

type fx struct {
	w        *world
	dispatch func(w *world, env *ed.Env, args []any) error
	finish   func(w *world, env *ed.Env, args []any) error
}

func (f *fx) Dispatch(env *ed.Env, args []any) error {
	jitter()
	if f.dispatch == nil {
		return nil
	}
	return f.dispatch(f.w, env, args)
}

func (f *fx) Finish(env *ed.Env, args []any) error {
	jitter()
	if f.finish == nil {
		return nil
	}
	return f.finish(f.w, env, args)
}

func register(d *ed.Dispatcher, w *world) {
	reg := func(name string,
		dispatch, finish func(w *world, env *ed.Env, args []any) error) {
		d.Register(name, func() ed.Event { return &fx{w: w, dispatch: dispatch, finish: finish} })
	}
	traceDispatch := func(w *world, env *ed.Env, args []any) error {
		w.add("dispatch", args[0])
		return nil
	}
	traceFinish := func(w *world, env *ed.Env, args []any) error {
		w.add("finish", args[0])
		return nil
	}
	reg("FxLog", traceDispatch, traceFinish)
	reg("FxThen", traceDispatch, func(w *world, env *ed.Env, args []any) error {
		w.add("finish", args[0])
		env.Enqueue(items(args[1:])...)
		return nil
	})
	reg("FxId", nil, func(w *world, env *ed.Env, args []any) error {
		w.add("id", args[0], env.ID)
		return nil
	})
	reg("FxFail", func(w *world, env *ed.Env, args []any) error {
		w.add("dispatch", args[0])
		return errors.New("FxFail: dispatch error (expected)")
	}, traceFinish)
	reg("FxLatch", func(w *world, env *ed.Env, args []any) error {
		w.add("dispatch", args[0])
		<-w.latch(fmt.Sprint(args[1]))
		return nil
	}, traceFinish)
	reg("FxSwitchOff", func(w *world, env *ed.Env, args []any) error {
		w.add("dispatch", args[0])
		env.Dispatcher.SetSwitch(false)
		return nil
	}, traceFinish)
	reg("FxFinishFail", traceDispatch, func(w *world, env *ed.Env, args []any) error {
		env.Enqueue(items(args[1:])...)
		w.add("finish", args[0])
		return errors.New("FxFinishFail: finish error (expected)")
	})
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

// ---------------------------------------------------------------------
// dispatch scenarios
// ---------------------------------------------------------------------

type scenario map[string]any

type harness struct {
	sc scenario
	d  *ed.Dispatcher
	w  *world
}

func newHarness(sc scenario) *harness {
	w := &world{latches: map[string]chan struct{}{}}
	var opts []ed.Option
	opts = append(opts, ed.WithLogger(ed.DiscardLogger()))
	if sc["dispatch"] == "cs" {
		opts = append(opts, ed.WithCS())
	}
	d := ed.New("fx", opts...)
	register(d, w)
	return &harness{sc: sc, d: d, w: w}
}

func (h *harness) signature() string {
	return fmt.Sprint(h.d.QueueLen(), len(h.w.snapshot()), h.d.Live())
}

func (h *harness) settle() error {
	deadline := time.Now().Add(settleLimit)
	last, stable := "", 0
	for time.Now().Before(deadline) {
		sig := h.signature()
		if sig == last {
			stable++
		} else {
			stable = 0
		}
		last = sig
		if stable >= settlePolls && h.d.QueueLen() == 0 {
			return nil
		}
		time.Sleep(pollEvery)
	}
	return fmt.Errorf("did not settle: queue, trace, live = %s", last)
}

func (h *harness) step(st map[string]any) error {
	jitter()
	switch op := st["op"]; op {
	case "inject":
		h.d.Enqueue(items(st["items"].([]any))...)
	case "settle":
		return h.settle()
	case "release_latch":
		h.w.open(fmt.Sprint(st["key"]))
	case "switch":
		h.d.SetSwitch(st["on"].(bool))
	case "clear_cs_waits":
		key, _ := st["key"].(string)
		h.d.ClearCSWaits(key)
	case "expect":
		if exp, ok := st["trace"].(map[string]any); ok {
			return checkTrace(h.w.snapshot(), exp)
		}
	default:
		return fmt.Errorf("unknown op %v", op)
	}
	return nil
}

func (h *harness) run() (err error) {
	go h.d.Run()
	defer func() {
		h.w.openAll()
		h.d.ClearCSWaits("")
		h.d.Stop()
		select {
		case <-h.d.Done():
		case <-time.After(2 * time.Second):
			if err == nil {
				err = errors.New("dispatcher did not stop")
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
	return newHarness(sc).run()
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
