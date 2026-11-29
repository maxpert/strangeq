package wirelint

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// recorder stands in for *testing.T so the tests can assert that a lint fails.
type recorder struct {
	errs  []string
	fatal bool
}

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}
func (r *recorder) Fatalf(format string, args ...any) {
	r.fatal = true
	r.Errorf(format, args...)
}

func fixture(name string) string { return filepath.Join("testdata", name) }

func TestIO8WirelintCatchesMultiNameField(t *testing.T) {
	var r recorder
	OnePerLine(&r, fixture("multiname_wire.go"))
	if len(r.errs) != 2 {
		t.Fatalf("want 2 findings (Bad.A,B and Nested.Inner P,Q), got %d: %v", len(r.errs), r.errs)
	}
	if !strings.Contains(r.errs[0], "A, B") || !strings.Contains(r.errs[1], "P, Q") {
		t.Fatalf("findings should name the fields: %v", r.errs)
	}

	r = recorder{}
	OnePerLine(&r, fixture("onefield_wire.go"))
	if len(r.errs) != 0 {
		t.Fatalf("one field per line (and an embed) must pass, got %v", r.errs)
	}
}

func TestIO8WirelintCatchesUnboundedHeader(t *testing.T) {
	for _, name := range []string{"unchecked_gen.go", "unchecked_map_gen.go", "check_after_make_gen.go", "check_no_return_gen.go"} {
		t.Run(name, func(t *testing.T) {
			var r recorder
			HeadersBounded(&r, fixture(name))
			if len(r.errs) != 1 || !strings.Contains(r.errs[0], "zb000") {
				t.Fatalf("want one finding naming the header variable, got %v", r.errs)
			}
		})
	}

	t.Run("struct field-count header passes", func(t *testing.T) {
		var r recorder
		HeadersBounded(&r, fixture("struct_header_gen.go"))
		if len(r.errs) != 0 {
			t.Fatalf("a field-count header never sizes a make, got %v", r.errs)
		}
	})
	t.Run("limit, fixed length and bounded types pass", func(t *testing.T) {
		var r recorder
		HeadersBounded(&r, fixture("checked_gen.go"), "Infos", "Names")
		if len(r.errs) != 0 {
			t.Fatalf("got %v", r.errs)
		}
	})
}

func TestIO8WirelintRealGeneratedNestedHeaders(t *testing.T) {
	// Real msgp v1.6.5 output. Item.Inner is limit=5, but the map inside it is not, so Item's map
	// header (zb0004) and the array header inside that map (zb0005) are unbounded. Item2's own
	// decoder has the same two headers (zb0002, zb0003), also unbounded.
	var r recorder
	HeadersBounded(&r, fixture("nested_unbounded_gen.go"))
	want := []string{"Item.UnmarshalMsg is sized by header zb0004", "Item.UnmarshalMsg is sized by header zb0005",
		"Item2.UnmarshalMsg is sized by header zb0002", "Item2.UnmarshalMsg is sized by header zb0003"}
	if len(r.errs) != len(want) {
		t.Fatalf("want %d findings, got %d: %v", len(want), len(r.errs), r.errs)
	}
	for i, w := range want {
		if !strings.Contains(r.errs[i], w) {
			t.Fatalf("finding %d should contain %q: %s", i, w, r.errs[i])
		}
	}
}

func TestIO8WirelintGuardForms(t *testing.T) {
	var r recorder
	HeadersBounded(&r, fixture("guards_gen.go"))
	// a and b are bounded (conversion, named constant); c, d, e, f are not; g is read by a
	// non-msgp package and is not a header; the blank header names no variable.
	want := []string{" c ", " d ", " e ", " f "}
	if len(r.errs) != len(want) {
		t.Fatalf("want %d findings, got %d: %v", len(want), len(r.errs), r.errs)
	}
	for i, w := range want {
		if !strings.Contains(r.errs[i], "UnmarshalMsg is sized by header"+w) {
			t.Fatalf("finding %d should name header%q: %s", i, w, r.errs[i])
		}
	}
}

func TestIO8WirelintBoundedFieldsAndInputs(t *testing.T) {
	var r recorder
	HeadersBounded(&r, fixture("checked_gen.go"), "Infos", "Missing")
	if len(r.errs) != 1 || !strings.Contains(r.errs[0], "Missing") {
		t.Fatalf("a bounded field with no .UnmarshalMsg(bts) call must be reported, got %v", r.errs)
	}

	r = recorder{}
	HeadersBounded(&r, fixture("no_unmarshal_gen.go"))
	if len(r.errs) != 1 || !strings.Contains(r.errs[0], "no UnmarshalMsg") {
		t.Fatalf("a file with no UnmarshalMsg must not pass silently, got %v", r.errs)
	}

	r = recorder{}
	HeadersBounded(&r, fixture("does_not_exist.go"))
	if !r.fatal {
		t.Fatal("a missing file must be fatal")
	}
	r = recorder{}
	OnePerLine(&r, fixture("does_not_exist.go"))
	if !r.fatal {
		t.Fatal("a missing file must be fatal")
	}
}

func TestIO8WirelintRealTestingT(t *testing.T) {
	OnePerLine(t, fixture("onefield_wire.go"))
	HeadersBounded(t, fixture("struct_header_gen.go"))
}
