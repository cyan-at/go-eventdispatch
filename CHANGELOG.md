# Changelog

## v0.3.0 (unreleased)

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
