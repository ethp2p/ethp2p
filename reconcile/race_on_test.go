//go:build race

package reconcile_test

// raceEnabled reports whether this test binary was built with -race. Timing
// budgets are asserted against instrumented code, which the race detector
// inflates by an order of magnitude for arithmetic- and slice-heavy work.
const raceEnabled = true
