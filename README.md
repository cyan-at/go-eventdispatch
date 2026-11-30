# go-eventdispatch

Go implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched on its own goroutine, and finished — and only an event's
`Finish` decides what is dispatched next.

**eventdispatch spec v0.3: base** (core, queue, cs). Module versions
v0.3.x implement spec 0.3.

## Install

1. **Package:** [`github.com/pontlabsai/go-eventdispatch` on pkg.go.dev](https://pkg.go.dev/github.com/pontlabsai/go-eventdispatch) (Go 1.22+).
2. **Install:** `go get github.com/pontlabsai/go-eventdispatch@latest`.
3. **Use:** `import ed "github.com/pontlabsai/go-eventdispatch"`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```go
package main

import (
	"fmt"

	ed "github.com/pontlabsai/go-eventdispatch"
)

// Greet prints, then hands off to the next event.
type Greet struct{}

func (Greet) Dispatch(env *ed.Env, args []any) error {
	fmt.Println("hello,", args[0])
	return nil
}

func (Greet) Finish(env *ed.Env, args []any) error {
	env.Enqueue(ed.Item{"Bye", args[0]})
	return nil
}

type Bye struct{ done chan struct{} }

func (Bye) Dispatch(*ed.Env, []any) error { return nil }
func (b Bye) Finish(env *ed.Env, args []any) error {
	fmt.Println("bye,", args[0])
	close(b.done)
	return nil
}

func main() {
	done := make(chan struct{})
	d := ed.New("main", ed.WithCS())
	d.Register("Greet", func() ed.Event { return Greet{} })
	d.Register("Bye", func() ed.Event { return Bye{done} })
	go d.Run()

	// waits for a round of "a" and "b", then runs Greet
	d.Enqueue(ed.Item{"CSWait", "a,b", "main", "Greet", "world"})
	d.Enqueue(ed.Item{"CSRelease", "a,b", 0, 0})
	<-done
	d.Stop()
}
```

## Concepts

- **Item**: `[]any{name, arg1, ...}`, as decoded from JSON.
- **Event**: `Dispatch(env, args)` does the work on its own goroutine;
  `Finish(env, args)` runs when it returns and enqueues what is next.
  An error or panic in `Dispatch` releases the event without `Finish`;
  one in `Finish` is logged and the dispatcher carries on.
- **Dispatcher**: `New(name, opts...)`, `Register`, `Enqueue`, `Run`,
  `Stop`. The dispatch switch (`SetSwitch(false)`) stops all further
  dispatching until it is turned back on.
- **CS** (`WithCS()`): `CSWait` holds a pending item until every one of
  its lefts has been released by `CSRelease`; `ClearCSWaits` releases
  waits without their pending items.
- **Clockless**: nothing in this package waits on a timer.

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
