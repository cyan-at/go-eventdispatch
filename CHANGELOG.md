# Changelog

## v0.3.3

Restructured into the trunk of spec 0.3.3, with the reference's type
names and chain, and adds the sim and recording profiles. **Breaking:**
the v0.3.0 API (`New`, `Dispatcher` struct, `Registry`, `Env`,
`WithCS`) is gone.

- Levels: `EventDispatch` → `BlackboardQueueCVED` → `CSBQCVED` →
  `SimClockCSBQCVED` → `SimClockRecordingDispatch`, and
  `WallClockRecordingDispatch` (embeds `CSBQCVED`). Each embeds the one
  above; branch by embedding and `Bind`.
- Events embed `CommonEvent`, `SimEvent` or `RecordingEventBase`; an
  `EventType` (constructor and deserialize) is kept on the blackboard
  under the event's name.
- The blackboard is the registry and holds `<name>_queue`, `<name>_cv`,
  `<name>_hb`, `<name>_dispatch`, `volatile` and `recordings`.
- Hooks: `Dispatch`, `DispatchFinish`, `ReserveEventID` /
  `ReleaseEventID`, `Idle`, `PriorCb`, `Drain`, `DoDispatch`, `PostCb`,
  `AfterDrain`, `StepWorld`, `EngineAttached`, `Cancel`.
- Passes all 58 conformance scenarios of the claimed profiles (spec
  v0.3.3), including the trunk branches, under `-race` and stress.

## v0.3.0

First release: eventdispatch spec v0.3, base profile (core, queue, cs).

- Core: `Event` (`Dispatch`, `Finish`), `Registry`, `Blackboard`,
  dispatch switch. A failed or panicking `Dispatch` releases the event
  without `Finish`; a failing or panicking `Finish` is logged.
- Queue: `Dispatcher` drains a batch at a time; ids sequential, wrapping
  at 30000; failed items are skipped.
- CS: `CompositeSemaphore` (rounds swap their rights out in O(1);
  released rights are forgotten; lefts change only between rounds),
  `CSWait`, `CSRelease`, the CS gate (CSWaits never overlap, within a
  batch too; the gate opens once every CSWait is waiting), and
  `ClearCSWaits`.
- Conformance: all base-profile scenarios of the spec pass, including
  under `-race` and the stress mode.
