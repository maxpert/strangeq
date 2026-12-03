package main

import (
	"bufio"
	"bytes"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// ceilings caps a benchmark metric by unit, as -ceiling 'copy-%=1,syncs/msg=0.0625'
// gives them. A no-regression comparison only says a metric got no worse than
// the baseline; a ceiling holds it to an absolute target whatever the
// baseline says.
type ceilings map[string]float64

// parseCeilings reads a comma-separated list of unit=value pairs. An empty
// string means no ceilings.
func parseCeilings(s string) (ceilings, error) {
	c := ceilings{}
	if s == "" {
		return c, nil
	}
	for _, pair := range strings.Split(s, ",") {
		unit, value, ok := strings.Cut(pair, "=")
		if !ok || unit == "" {
			return nil, fmt.Errorf("ceiling %q: want unit=value", pair)
		}
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, fmt.Errorf("ceiling %q: %w", pair, err)
		}
		c[unit] = v
	}
	return c, nil
}

// checkCeilings returns a failure for every benchmark whose mean value of a
// capped unit, over every sample of the new run in pkg's section, is above
// that unit's ceiling.
func checkCeilings(pkg string, body []byte, limits ceilings, matched map[string]bool) []regression {
	type key struct{ name, unit string }
	sums, counts := map[key]float64{}, map[key]int{}
	scanner := bufio.NewScanner(bytes.NewReader(body))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 4 || !strings.HasPrefix(fields[0], "Benchmark") {
			continue
		}
		// Name, iterations, then value/unit pairs.
		for i := 2; i+1 < len(fields); i += 2 {
			unit := fields[i+1]
			if _, capped := limits[unit]; !capped {
				continue
			}
			v, err := strconv.ParseFloat(fields[i], 64)
			if err != nil {
				continue
			}
			k := key{strings.TrimPrefix(fields[0], "Benchmark"), unit}
			sums[k] += v
			counts[k]++
			matched[unit] = true
		}
	}
	keys := make([]key, 0, len(sums))
	for k := range sums {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].name < keys[j].name || keys[i].name == keys[j].name && keys[i].unit < keys[j].unit
	})
	var over []regression
	for _, k := range keys {
		if mean := sums[k] / float64(counts[k]); mean > limits[k.unit] {
			over = append(over, regression{
				pkg:    pkg,
				name:   k.name,
				reason: fmt.Sprintf("%s mean %g is above its ceiling %g", k.unit, mean, limits[k.unit]),
			})
		}
	}
	return over
}

// unmatchedCeilings returns a failure for every ceiling no benchmark of the new
// run reported: a renamed metric or a dropped benchmark would otherwise leave
// its target enforced nowhere.
func unmatchedCeilings(limits ceilings, matched map[string]bool) []regression {
	units := make([]string, 0, len(limits))
	for unit := range limits {
		units = append(units, unit)
	}
	sort.Strings(units)
	var missing []regression
	for _, unit := range units {
		if !matched[unit] {
			missing = append(missing, regression{
				pkg:    "(ceilings)",
				name:   unit,
				reason: "has a ceiling but no benchmark in this run reported it",
			})
		}
	}
	return missing
}
