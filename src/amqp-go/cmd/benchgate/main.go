// Command benchgate is the no-regression referee for StrangeQ's perf
// gate. It compares a HEAD benchmark
// run against a local baseline (build/bench/baseline.txt) and
// fails if any in-scope benchmark's mean regresses by more than
// -max-delta-pct at p<0.05, or if any allocs/op (or other non-latency /op
// metric) increases at all, benchstat-significantly. A -ceiling caps a
// metric's mean in the new run absolutely, baseline or not (ceiling.go).
//
// Both inputs may contain benchmarks from several packages appended
// together (see the Makefile's bench-gate/bench-baseline-refresh targets,
// one `go test <pkg> ...` invocation per in-scope package). benchgate splits
// each input by its "pkg:" markers and runs a separate benchstat comparison
// per package, so two benchmarks that happen to share a name in different
// packages are never compared against each other.
//
// Usage:
//
//	go run ./cmd/benchgate -baseline build/bench/baseline.txt -new build/bench/new.txt
package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is main's testable body: it returns a process exit code instead of
// calling os.Exit directly, and writes to the given streams instead of
// os.Stdout/os.Stderr so tests can capture output.
func run(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args)
	if err != nil {
		fmt.Fprintln(stderr, "benchgate:", err)
		return 2
	}

	baselineData, err := os.ReadFile(cfg.baselinePath)
	if err != nil {
		fmt.Fprintf(stderr, "benchgate: reading baseline %s: %v\n", cfg.baselinePath, err)
		return 2
	}
	newData, err := os.ReadFile(cfg.newPath)
	if err != nil {
		fmt.Fprintf(stderr, "benchgate: reading new run %s: %v\n", cfg.newPath, err)
		return 2
	}

	baselineByPkg, _ := mergeSections(splitByPackage(baselineData))
	newByPkg, newOrder := mergeSections(splitByPackage(newData))

	if err := os.MkdirAll(cfg.scratchDir, 0o755); err != nil {
		fmt.Fprintf(stderr, "benchgate: creating scratch dir %s: %v\n", cfg.scratchDir, err)
		return 2
	}

	// Comparability is checked for every package before any package is
	// compared. A gate that prints "pkg/a: PASS" and only then discovers it
	// cannot compare pkg/b has already published a number it has no basis
	// for; and a reader who sees one PASS line reasonably assumes the run
	// was a run. Bail before emitting anything.
	if !checkComparable(baselineByPkg, newByPkg, newOrder, stderr) {
		return 2
	}

	var allRegressions []regression
	anyCompared := false
	ceilingMatched := map[string]bool{}
	for _, pkg := range newOrder {
		overCeiling := checkCeilings(pkg, newByPkg[pkg], cfg.ceilings, ceilingMatched)
		allRegressions = append(allRegressions, overCeiling...)
		baselineBody, ok := baselineByPkg[pkg]
		if !ok {
			fmt.Fprintf(stdout,
				"benchgate: %s: no baseline section found; new benchmark(s) not yet in the baseline; "+
					"skipping (run make bench-baseline-refresh once these are reviewed)\n", pkg)
			continue
		}

		csvOut, err := runBenchstat(cfg.toolsDir, cfg.scratchDir, pkg, baselineBody, newByPkg[pkg], cfg.alpha)
		if err != nil {
			fmt.Fprintf(stderr, "benchgate: %s: running benchstat: %v\n", pkg, err)
			return 2
		}
		anyCompared = true

		results, err := parseBenchstatCSV(csvOut)
		if err != nil {
			fmt.Fprintf(stderr, "benchgate: %s: %v\n", pkg, err)
			return 2
		}

		regressions := evaluate(pkg, results, cfg.maxDeltaPct)
		allRegressions = append(allRegressions, regressions...)

		if len(regressions) == 0 && len(overCeiling) == 0 {
			fmt.Fprintf(stdout, "benchgate: %s: PASS (%d benchmark result rows compared)\n", pkg, len(results))
		}
	}
	allRegressions = append(allRegressions, unmatchedCeilings(cfg.ceilings, ceilingMatched)...)

	// A package the baseline covers but this run has none of is the
	// package-wide version of statusMissingFromNew (evaluate.go): every
	// benchmark in it was dropped, not just one, most likely because a
	// whole `go test <pkg> -bench=...` invocation was removed from the
	// Makefile or its regex stopped matching anything. Silently accepting
	// that would let the gate's own scope shrink to nothing without anyone
	// noticing. That is a hard failure, not an info line.
	for _, pkg := range sortedKeys(baselineByPkg) {
		if _, ok := newByPkg[pkg]; !ok {
			allRegressions = append(allRegressions, regression{
				pkg:  pkg,
				name: "(entire package)",
				reason: "is in the baseline but this run has no section for it" +
					" (removed from the Makefile, or its -bench filter now matches nothing)",
			})
		}
	}

	if len(allRegressions) > 0 {
		fmt.Fprintln(stderr, "benchgate: FAIL; regression(s) exceeding the gate:")
		for _, r := range allRegressions {
			fmt.Fprintln(stderr, "  "+r.String())
		}
		return 1
	}

	if !anyCompared {
		fmt.Fprintln(stderr, "benchgate: no package present in both baseline and new run; nothing was actually gated")
		return 2
	}

	fmt.Fprintln(stdout, "benchgate: PASS; no regression exceeding the gate")
	return 0
}

// checkComparable checks that, for every package present on both sides,
// the baseline and the new run were produced under the same benchstat
// configuration (goos/goarch/cpu). It reports true when the whole run is
// comparable, and otherwise writes a hard error to stderr naming every
// mismatching key.
//
// This exists because a hardware-mismatched baseline has two distinct failure
// modes, both of which the gate exhibits when it compares across machines:
//
//   - When the benchmark names also differ (GOMAXPROCS is part of a
//     benchmark's name, so an M4 Max/16-CPU baseline yields "-16" suffixes
//     and a 12-CPU run yields "-12"), benchstat emits degenerate
//     single-configuration tables and the parser turned raw metric values
//     into percentages: 41 fabricated regressions in one run.
//   - When the benchmark names happen to match (same GOMAXPROCS, different
//     silicon), the gate compared two machines against each other and
//     reported the result as an ordinary verdict, with nothing in the output
//     to indicate it.
//
// The second is the more dangerous of the two, and it is the reason this
// check is not "detect the degenerate table shape": that shape is a symptom,
// visible only in the first case.
//
// The CPU count and model are deliberately not normalised away. They are part
// of what makes two benchmark runs comparable, so a mismatch is a fact about
// the measurement, not noise in the naming. The resolution is to refresh the
// baseline on the machine doing the gating (make bench-baseline-refresh) and
// review the diff, or to run the gate where the baseline was captured.
func checkComparable(baselineByPkg, newByPkg map[string][]byte, newOrder []string, stderr io.Writer) bool {
	type pkgDiff struct {
		pkg   string
		diffs []string
	}
	var bad []pkgDiff
	for _, pkg := range newOrder {
		baselineBody, ok := baselineByPkg[pkg]
		if !ok {
			continue // reported separately as a not-yet-baselined package
		}
		diffs := configMismatch(sectionConfig(baselineBody), sectionConfig(newByPkg[pkg]))
		if len(diffs) > 0 {
			bad = append(bad, pkgDiff{pkg: pkg, diffs: diffs})
		}
	}
	if len(bad) == 0 {
		return true
	}

	fmt.Fprintln(stderr, "benchgate: CANNOT COMPARE; the baseline and this run were not produced under the same")
	fmt.Fprintln(stderr, "  benchstat configuration, so no delta between them would mean anything. No verdict is")
	fmt.Fprintln(stderr, "  reported below, and none should be inferred from the absence of one.")
	for _, b := range bad {
		fmt.Fprintf(stderr, "  %s:\n", b.pkg)
		for _, d := range b.diffs {
			fmt.Fprintf(stderr, "    %s\n", d)
		}
	}
	fmt.Fprintln(stderr, "  Fix: re-capture the baseline on this machine with `make bench-baseline-refresh` and")
	fmt.Fprintln(stderr, "  review the diff, or run the gate on the machine the baseline came from. The CPU model")
	fmt.Fprintln(stderr, "  and count are part of what makes two runs comparable; the gate will not normalise them away.")
	return false
}

// runBenchstat writes baselineBody/newBody to pkg-scoped scratch files and
// invokes the pinned benchstat (tools/go.mod) on them, returning its
// -format=csv stdout.
func runBenchstat(toolsDir, scratchDir, pkg string, baselineBody, newBody []byte, alpha float64) ([]byte, error) {
	safe := sanitizePkgName(pkg)
	oldFile := filepath.Join(scratchDir, safe+"-baseline.txt")
	newFile := filepath.Join(scratchDir, safe+"-new.txt")

	if err := os.WriteFile(oldFile, baselineBody, 0o644); err != nil {
		return nil, fmt.Errorf("writing %s: %w", oldFile, err)
	}
	if err := os.WriteFile(newFile, newBody, 0o644); err != nil {
		return nil, fmt.Errorf("writing %s: %w", newFile, err)
	}

	absOld, err := filepath.Abs(oldFile)
	if err != nil {
		return nil, err
	}
	absNew, err := filepath.Abs(newFile)
	if err != nil {
		return nil, err
	}

	cmd := exec.Command("go", "run", "-C", toolsDir,
		"golang.org/x/perf/cmd/benchstat",
		"-format=csv",
		"-alpha", fmt.Sprintf("%g", alpha),
		absOld, absNew,
	)
	out, err := cmd.Output()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("benchstat: %w\n%s", err, exitErr.Stderr)
		}
		return nil, fmt.Errorf("benchstat: %w", err)
	}
	return out, nil
}

// sortedKeys returns m's keys in sorted order, for deterministic output
// ordering (map iteration order is randomized).
func sortedKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// sanitizePkgName turns an import path into a filesystem-safe file name
// stem (import paths contain '/', which would otherwise create unwanted
// subdirectories under scratchDir).
func sanitizePkgName(pkg string) string {
	out := make([]rune, 0, len(pkg))
	for _, r := range pkg {
		switch r {
		case '/', '\\', ':', ' ':
			out = append(out, '_')
		default:
			out = append(out, r)
		}
	}
	return string(out)
}
