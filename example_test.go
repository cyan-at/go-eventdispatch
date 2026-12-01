package eventdispatch_test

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

// Bye prints and signals the end.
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

func Example() {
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
	// Output:
	// hello, world
	// bye, world
}
