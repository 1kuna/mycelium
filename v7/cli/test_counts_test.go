package cli

import (
	"strings"
	"testing"
)

func TestSwiftOutcomeCounts(t *testing.T) {
	const old = "Test Suite 'FixturePackageTests.xctest' passed at 2026-01-01 00:00:00.000.\n" +
		"\t Executed 2 tests, with 0 failures (0 unexpected) in 0.002 (0.002) seconds\n" +
		"Test Suite 'All tests' passed at 2026-01-01 00:00:00.000.\n" +
		"\t Executed 2 tests, with 0 failures (0 unexpected) in 0.002 (0.002) seconds\n"
	const emptyOld = "Test Suite 'All tests' passed at 2026-01-01 00:00:00.000.\n" +
		"\t Executed 0 tests, with 0 failures (0 unexpected) in 0.000 (0.001) seconds\n"
	const newPass = "✔ Test run with 3 tests in 0 suites passed after 0.001 seconds.\n"
	const newFail = "✘ Test run with 3 tests in 0 suites failed after 0.001 seconds with 1 issue.\n"
	const emptyNew = "✔ Test run with 0 tests in 0 suites passed after 0.001 seconds.\n"
	for _, tc := range []struct {
		name, log, want string
		failed          bool
	}{
		{name: "XCTest only", log: old + emptyNew, want: "Executed 2 tests, with 0 failures (0 unexpected) in 0.002 (0.002) seconds"},
		{name: "XCTest failure", log: strings.ReplaceAll(strings.ReplaceAll(old, "' passed", "' failed"), "0 failures", "1 failure") + emptyNew,
			want: "Executed 2 tests, with 1 failure (0 unexpected) in 0.002 (0.002) seconds", failed: true},
		{name: "Swift Testing only", log: emptyOld + newPass, want: strings.TrimSpace(newPass)},
		{name: "Swift Testing failure", log: emptyOld + newFail, want: strings.TrimSpace(newFail), failed: true},
		{name: "mixed after a long gap", log: old + strings.Repeat("progress\n", 50) + newPass, want: "5 tests (2 XCTest, 3 Swift Testing)"},
		{name: "mixed failure", log: strings.ReplaceAll(old, "0 failures", "1 failure") + newFail, want: "5 tests (2 XCTest, 3 Swift Testing)", failed: true},
		{name: "several XCTest runs", log: old + old, want: "4 XCTest tests"},
		{name: "failed before tests", log: "error: build failed\n", failed: true},
		{name: "known empty", log: emptyOld + emptyNew, want: strings.TrimSpace(emptyNew)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := outcomeText(tc.log, tc.failed, outcomeBytes)
			if got != tc.want {
				t.Fatalf("counts %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEmptyRunnerTotalsDoNotDisplaceTests(t *testing.T) {
	for _, tc := range []struct {
		log, want string
	}{
		{"==== 2 passed in 0.03s ====\n==== no tests ran in 0.01s ====\n", "2 passed in 0.03s"},
		{"ℹ tests 1\nℹ pass 1\nℹ tests 0\n", "ℹ tests 1; ℹ pass 1"},
		{"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n" +
			"test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
			"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s"},
		{"ok  \texample.test/pkg\t0.003s\n?   \texample.test/empty\t[no test files]\n", ""},
		{"ℹ tests 0\n", "ℹ tests 0"},
	} {
		got, _, _ := outcomeText(tc.log, false, outcomeBytes)
		if got != tc.want {
			t.Errorf("for %q, counts %q, want %q", tc.log, got, tc.want)
		}
	}
}

func TestNonSwiftTotalsOnlyUseLogTail(t *testing.T) {
	log := "2 errors\n" + strings.Repeat("progress\n", 50) + "==== 3 passed in 0.03s ====\n"
	got, _, _ := outcomeText(log, false, outcomeBytes)
	const want = "3 passed in 0.03s"
	if got != want {
		t.Fatalf("counts %q, want %q", got, want)
	}
}
