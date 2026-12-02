// Package eventdispatch runs work as Events: each is constructed from a
// serialized queue item, dispatched on its own goroutine, and finished;
// only an event's Finish decides what is dispatched next.
//
// It implements the eventdispatch specification v0.3.3 -- base, sim and
// recording, on the trunk: https://github.com/pontlabsai/eventdispatch-spec
//
// The trunk follows the reference, python-eventdispatch, level by level:
//
//	EventDispatch
//	└─ BlackboardQueueCVED
//	   └─ CSBQCVED
//	      ├─ SimClockCSBQCVED
//	      │  └─ SimClockRecordingDispatch
//	      └─ WallClockRecordingDispatch
//
// Each level embeds the one above it. To branch, embed a level in a
// struct, override the hooks you need, and call Bind with the outer
// value so the level calls the overrides.
//
// The blackboard is the registry: event types are kept under their
// names, and each dispatch keeps `<name>_queue`, `<name>_cv`,
// `<name>_hb` and `<name>_dispatch` there.
//
// Queue items are []any of the form [name, arg1, arg2, ...], as they
// arrive from JSON: numbers are float64, strings are strings.
package eventdispatch

// SpecVersion is the eventdispatch specification version this package
// implements. Module versions v0.3.x implement spec 0.3.
const SpecVersion = "0.3"
