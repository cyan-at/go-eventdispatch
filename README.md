# go-eventdispatch

Go implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched on its own goroutine, and finished — and only an event's
`Finish` decides what is dispatched next.

**eventdispatch spec v0.3.3: base, sim, recording, on the trunk.**
Module versions v0.3.x implement spec 0.3. The types, their names and
their chain match the reference,
[python-eventdispatch](https://github.com/pontlabsai/python-eventdispatch).

## Install

1. **Package:** [`github.com/pontlabsai/go-eventdispatch` on pkg.go.dev](https://pkg.go.dev/github.com/pontlabsai/go-eventdispatch) (Go 1.22+).
2. **Install:** `go get github.com/pontlabsai/go-eventdispatch@latest`.
3. **Use:** `import ed "github.com/pontlabsai/go-eventdispatch"`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch) · [Rust](https://github.com/pontlabsai/rust-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```go
package main

import (
	"fmt"

	ed "github.com/pontlabsai/go-eventdispatch"
)

// Greet prints, then hands off to the next event.
type Greet struct{ ed.CommonEvent }

func (*Greet) Dispatch(_ ed.Dispatcher, args []any) (any, error) {
	fmt.Println("hello,", args[0])
	return nil, nil
}

func (*Greet) Finish(d ed.Dispatcher, args []any) error {
	return ed.Enqueue(d, ed.Item{"Bye", args[0]})
}

type Bye struct {
	ed.CommonEvent
	done chan struct{}
}

func (*Bye) Dispatch(ed.Dispatcher, []any) (any, error) { return nil, nil }

func (b *Bye) Finish(_ ed.Dispatcher, args []any) error {
	fmt.Println("bye,", args[0])
	close(b.done)
	return nil
}

func main() {
	done := make(chan struct{})
	bb := ed.NewBlackboard() // the blackboard is the registry
	bb.Set("Greet", ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &Greet{ed.NewCommonEvent(id, bb)}
	}))
	bb.Set("Bye", ed.NewEventType(func(id int, bb *ed.Blackboard) ed.Event {
		return &Bye{CommonEvent: ed.NewCommonEvent(id, bb), done: done}
	}))

	d := ed.NewCSBQCVED(bb, "main")
	d.Start()
	// waits for a round of "a" and "b", then runs Greet
	d.Enqueue(ed.Item{"CSWait", "a,b", "main", "Greet", "world"})
	d.Enqueue(ed.Item{"CSRelease", "a,b", 0, 0})
	<-done
	d.Stop()
	<-d.Done()
}
```

## The trunk

Each level embeds the one above it, and every level is usable on its
own and as a base to branch from (spec `trunk.md`):

| Type | Embeds | Adds |
|---|---|---|
| `EventDispatch` | | `Dispatch(ev, args)` on its own goroutine, then `DispatchFinish`; the switch; pooled ids |
| `BlackboardQueueCVED` | `EventDispatch` | `<name>_queue`, `<name>_cv`, `<name>_hb` on the blackboard; `Run(bb, prefix)` drains the queue |
| `CSBQCVED` | `BlackboardQueueCVED` | `CSWait` / `CSRelease`: the composite-semaphore gate |
| `SimClockCSBQCVED` | `CSBQCVED` | a sim clock; `StepWorld`, `Cancel`, `Now` |
| `SimClockRecordingDispatch` | `SimClockCSBQCVED` | a record per completion, on the sim clock |
| `WallClockRecordingDispatch` | `CSBQCVED` | a record per completion, on the wall clock |

1. **Blackboard**: shared by every dispatch on it. It holds the event
   types by name (`bb.Set("Greet", greetType)`), each dispatch
   (`<name>_dispatch`), its queue keys, the CS state (`volatile`) and
   `recordings`.
2. **Item**: `[]any{name, arg1, ...}`, as decoded from JSON. An
   `EventType` holds the constructor, `New(eventID, bb)`, and the
   `Deserialize(ed, bb, tokens)`.
3. **Event**: embed `CommonEvent` (or `SimEvent`, `RecordingEventBase`).
   `Dispatch(ed, args)` does the work on its own goroutine; `Finish(ed, args)`
   runs when it returns and enqueues what is next (`ed.Enqueue(d, items...)`).
   An error or panic in `Dispatch` releases the event without `Finish`;
   one in `Finish` is logged and the dispatch carries on.
4. **Run**: `Run(bb, prefix)` waits while `Idle`, then runs one cycle:
   `PriorCb` (false closes the gate), `Drain` → `DoDispatch(item)` per
   item, `PostCb`, then `AfterDrain(gateOpen)`. `Start`, `Stop` and
   `Done` run it on a goroutine.
5. **Switch**: `SetSwitch(false)` refuses dispatches (items are dropped)
   until it is turned back on.
6. **CS**: `CSWait` holds a pending item until every one of its lefts
   has been released by `CSRelease`; `ClearCSWaits(bb, key)` releases
   waits without their pending items.

### Branching

Embed a level, override only the hooks you need, and `Bind` the outer
value so the level calls your overrides; call the level's own method
for `super`:

```go
type Routed struct{ *ed.BlackboardQueueCVED }

func (r *Routed) DoDispatch(bb *ed.Blackboard, it ed.Item) bool {
	if it[0] == "Alias" {
		it = append(ed.Item{"Greet"}, it[1:]...)
	}
	return r.BlackboardQueueCVED.DoDispatch(bb, it)
}

r := &Routed{ed.NewBlackboardQueueCVED(bb, "main")}
r.Bind(r)
```

## Sim clock and recording

`SimClockCSBQCVED` runs events on a simulated clock that moves only
when an event completes: an event embedding `SimEvent` returns its
duration from `Dispatch`, and its `Finish` runs at completion time, in
completion-time order, ties in quote order. Override `StepWorld` (and
`EngineAttached`) to step an engine's world before each completion.

A `RecordingEvent` (embed `RecordingEventBase`, implement `RunOutcome`)
gets a record per completion from `SimClockRecordingDispatch` or
`WallClockRecordingDispatch`, in `bb["recordings"]`; `Take(timeout)`
returns everything buffered. On the wall clock, `Cancel(id)` closes the
event's `PreemptChan`, and its PREEMPTED record is written when it returns.

## Tests

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
go test -race ./...                                    # unit + conformance
go test -race ./conformance/ -stress=10 -seed=1        # random delays at every hand-off
```

`SetHandoffHook` is the seam the stress mode uses: it is called wherever
work moves between goroutines, and random delays there must never change
an outcome.

## License

Apache-2.0
