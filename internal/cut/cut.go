// Package cut implements the consistent-cut coordinator and participant state
// machines (IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME, with
// ABORT on any failure).
//
// See docs/architecture.md §4 and spec/cut.tla.
package cut
