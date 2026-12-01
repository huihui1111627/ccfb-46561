package selftest

import (
	"testing"
)

// TestSuite runs the same fixed-seed verification as cmd/selftest and fails
// the package test if any checkpoint or scenario fails.
func TestSuite(t *testing.T) {
	rep := Run()
	t.Log("\n" + RenderText(rep))
	if !rep.OK {
		t.Fatalf("self-test suite failed with %d top-level problem groups", len(rep.Problems))
	}
}
