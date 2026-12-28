package cli

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	xctestCount       = regexp.MustCompile(`^Executed ([0-9]+) tests?,`)
	swiftTestingCount = regexp.MustCompile(`^(?:[✔✘] )?Test run with ([0-9]+) tests? (?:passed|failed|in )`)
	positiveCount     = regexp.MustCompile(`(?i)\b[1-9][0-9]* (passed|failed|failures?|errors?)\b|^(ℹ|#) (tests|pass|fail) [1-9][0-9]*\b|^Ran [1-9][0-9]* tests?\b`)
	emptyTestRun      = regexp.MustCompile(`(?i)^no tests ran\b|^Ran 0 tests?\b|^(ℹ|#) tests 0\b|^test result: \w+\. 0 passed; 0 failed;`)
)

func testCounts(lines []string) string {
	xctest, swiftTesting := swiftCounts(lines)
	var totals []string
	hasTests := xctest.count > 0 || swiftTesting.count > 0
	for _, line := range lines {
		line = strings.Trim(line, "= \t")
		if xctestCount.MatchString(line) || swiftTestingCount.MatchString(line) {
			continue
		}
		if (countLine.MatchString(line) || emptyTestRun.MatchString(line)) && !failLine.MatchString(line) {
			totals = append(totals, line)
			hasTests = hasTests || positiveCount.MatchString(line)
		}
	}
	if hasTests {
		totals = slices.DeleteFunc(totals, emptyTestRun.MatchString)
	}
	totals = slices.Compact(totals)
	totals = totals[max(0, len(totals)-40):]
	if swift := swiftCountLine(xctest, swiftTesting, hasTests); swift != "" {
		totals = append(totals, swift)
	}
	return strings.Join(totals, "; ")
}

type runnerCount struct {
	count int
	runs  int
	last  string
}

func swiftCounts(lines []string) (xctest, swiftTesting runnerCount) {
	var fallback runnerCount
	allTests := false
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if match := xctestCount.FindStringSubmatch(line); match != nil {
			count, err := strconv.Atoi(match[1])
			if err == nil {
				if count > 0 || fallback.count == 0 {
					fallback = runnerCount{count, 1, line}
				}
				if allTests {
					xctest.count += count
					xctest.runs++
					xctest.last = line
				}
			}
		}
		if match := swiftTestingCount.FindStringSubmatch(line); match != nil {
			if count, err := strconv.Atoi(match[1]); err == nil {
				swiftTesting.count += count
				swiftTesting.runs++
				swiftTesting.last = line
			}
		}
		// XCTest repeats the same count for the test bundle and its enclosing
		// "All tests" suite. Only the enclosing suite counts toward the total.
		allTests = strings.HasPrefix(line, "Test Suite 'All tests' passed") ||
			strings.HasPrefix(line, "Test Suite 'All tests' failed")
	}
	if xctest.runs == 0 {
		xctest = fallback
	}
	return xctest, swiftTesting
}

func swiftCountLine(xctest, swiftTesting runnerCount, hasTests bool) string {
	switch {
	case xctest.count > 0 && swiftTesting.count > 0:
		return fmt.Sprintf("%d tests (%d XCTest, %d Swift Testing)", xctest.count+swiftTesting.count, xctest.count, swiftTesting.count)
	case xctest.count > 0:
		if xctest.runs == 1 {
			return xctest.last
		}
		return fmt.Sprintf("%d XCTest tests", xctest.count)
	case swiftTesting.count > 0:
		if swiftTesting.runs == 1 {
			return swiftTesting.last
		}
		return fmt.Sprintf("%d Swift Testing tests", swiftTesting.count)
	case !hasTests:
		return cmpOr(swiftTesting.last, xctest.last)
	default:
		return ""
	}
}
