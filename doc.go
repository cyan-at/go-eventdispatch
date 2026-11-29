// Package eventdispatch runs work as Events: each is constructed from a
// serialized queue item, dispatched on its own goroutine, and finished;
// only an event's Finish decides what is dispatched next.
//
// It implements the eventdispatch specification v0.3, base profile
// (core, queue, cs): https://github.com/cyan-at/eventdispatch-spec
//
// The base profile is clockless: nothing happens because time passes,
// only because an Event finished. There is no timer anywhere in this
// package.
//
// A minimal program:
//
//	d := eventdispatch.New("main", eventdispatch.WithCS())
//	d.Register("Hello", func() eventdispatch.Event { return &Hello{} })
//	go d.Run()
//	d.Enqueue(eventdispatch.Item{"Hello", "world"})
//
// Queue items are []any of the form [name, arg1, arg2, ...], as they
// arrive from JSON: numbers are float64, strings are strings.
package eventdispatch

// SpecVersion is the eventdispatch specification version this package
// implements. Module versions v0.3.x implement spec 0.3.
const SpecVersion = "0.3"
