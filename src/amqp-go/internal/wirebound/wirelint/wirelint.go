// Package wirelint holds the test-time lints for the IO8 wire files and their generated decoders.
// It takes a small interface that *testing.T satisfies, so the lints can also be run against
// fixtures that are expected to fail.
package wirelint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
)

// T is the part of *testing.T the lints use.
type T interface {
	Helper()
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// OnePerLine fails on any struct field declared together with another (`A, B T`). msgp drops the
// tag, omitempty and limit= of such a field.
func OnePerLine(t T, wireFile string) {
	t.Helper()
	fset, file := parse(t, wireFile)
	if file == nil {
		return
	}
	ast.Inspect(file, func(n ast.Node) bool {
		st, ok := n.(*ast.StructType)
		if !ok {
			return true
		}
		for _, f := range st.Fields.List {
			if len(f.Names) > 1 {
				names := make([]string, len(f.Names))
				for i, id := range f.Names {
					names[i] = id.Name
				}
				t.Errorf("%s: fields %s are declared together; declare one field per line", fset.Position(f.Pos()), strings.Join(names, ", "))
			}
		}
		return true
	})
}

// HeadersBounded lints a generated file. In every UnmarshalMsg body, each array or map header
// variable that sizes a make( must first pass an `if v > N { ...return }` or `if v != N { ...return }`
// check that dominates the make. A struct's own field-count header never sizes a make, so it is
// exempt. Each name in boundedFields must be decoded by a `.UnmarshalMsg(bts)` call on that field.
func HeadersBounded(t T, genFile string, boundedFields ...string) {
	t.Helper()
	fset, file := parse(t, genFile)
	if file == nil {
		return
	}
	called := map[string]bool{}
	found := false
	for _, d := range file.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "UnmarshalMsg" || fn.Body == nil {
			continue
		}
		found = true
		checkFunc(t, fset, fn)
		collectFieldCalls(fn.Body, called)
	}
	if !found {
		t.Errorf("%s: no UnmarshalMsg found; nothing was linted", genFile)
	}
	for _, f := range boundedFields {
		if !called[f] {
			t.Errorf("%s: bounded field %s has no .UnmarshalMsg(bts) call; msgp may have inlined it", genFile, f)
		}
	}
}

func parse(t T, path string) (*token.FileSet, *ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
		return nil, nil
	}
	return fset, file
}

type header struct {
	name       string
	pos, scope token.Pos // scope ends at the next assignment of the same variable
}

type guard struct {
	name       string
	from, upto token.Pos // the checked variable is bounded from `from` to the end of its block
}

func checkFunc(t T, fset *token.FileSet, fn *ast.FuncDecl) {
	t.Helper()
	body := fn.Body
	var headers []header
	ast.Inspect(body, func(n ast.Node) bool {
		if name, ok := headerAssign(n); ok {
			headers = append(headers, header{name: name, pos: n.Pos(), scope: body.End()})
		}
		return true
	})
	for i := range headers {
		for j := range headers {
			if headers[j].name == headers[i].name && headers[j].pos > headers[i].pos && headers[j].pos < headers[i].scope {
				headers[i].scope = headers[j].pos
			}
		}
	}

	var guards []guard
	ast.Inspect(body, func(n ast.Node) bool {
		list, end := stmtList(n)
		for _, s := range list {
			if ifs, ok := s.(*ast.IfStmt); ok {
				if name, ok := limitCheck(ifs); ok {
					guards = append(guards, guard{name: name, from: ifs.End(), upto: end})
				}
			}
		}
		return true
	})

	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if id, ok := call.Fun.(*ast.Ident); !ok || id.Name != "make" || len(call.Args) < 2 {
			return true
		}
		for _, h := range headers {
			if call.Pos() < h.pos || call.Pos() >= h.scope || !mentions(call.Args[1:], h.name) {
				continue
			}
			if !guarded(guards, h, call.Pos()) {
				t.Errorf("%s: make in %s is sized by header %s with no dominating limit check", fset.Position(call.Pos()), recvName(fn), h.name)
			}
		}
		return true
	})
}

func guarded(guards []guard, h header, at token.Pos) bool {
	for _, g := range guards {
		if g.name == h.name && g.from > h.pos && at >= g.from && at <= g.upto {
			return true
		}
	}
	return false
}

// headerAssign matches `v, bts, err = msgp.ReadArrayHeaderBytes(bts)` and the map form.
func headerAssign(n ast.Node) (string, bool) {
	as, ok := n.(*ast.AssignStmt)
	if !ok || len(as.Rhs) != 1 || len(as.Lhs) == 0 {
		return "", false
	}
	call, ok := as.Rhs[0].(*ast.CallExpr)
	if !ok {
		return "", false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || (sel.Sel.Name != "ReadArrayHeaderBytes" && sel.Sel.Name != "ReadMapHeaderBytes") {
		return "", false
	}
	if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "msgp" {
		return "", false
	}
	id, ok := as.Lhs[0].(*ast.Ident)
	if !ok || id.Name == "_" {
		return "", false
	}
	return id.Name, true
}

// stmtList returns the statements of a block or case clause and the position where they end.
func stmtList(n ast.Node) ([]ast.Stmt, token.Pos) {
	switch b := n.(type) {
	case *ast.BlockStmt:
		return b.List, b.End()
	case *ast.CaseClause:
		if len(b.Body) == 0 {
			return nil, token.NoPos
		}
		return b.Body, b.Body[len(b.Body)-1].End()
	}
	return nil, token.NoPos
}

// limitCheck matches `if v > N { ... return ... }` and `if v != N { ... return ... }`, where N is
// a literal or a named constant and v may be wrapped in a conversion such as int(v).
func limitCheck(ifs *ast.IfStmt) (string, bool) {
	be, ok := ifs.Cond.(*ast.BinaryExpr)
	if !ok || (be.Op != token.GTR && be.Op != token.NEQ) || !returns(ifs.Body) {
		return "", false
	}
	switch bound := be.Y.(type) {
	case *ast.BasicLit:
		if bound.Kind != token.INT {
			return "", false
		}
	case *ast.Ident:
	default:
		return "", false
	}
	id := unconvert(be.X)
	if id == nil {
		return "", false
	}
	return id.Name, true
}

func unconvert(e ast.Expr) *ast.Ident {
	for {
		switch x := e.(type) {
		case *ast.Ident:
			return x
		case *ast.ParenExpr:
			e = x.X
		case *ast.CallExpr:
			if len(x.Args) != 1 {
				return nil
			}
			e = x.Args[0]
		default:
			return nil
		}
	}
}

func returns(body *ast.BlockStmt) bool {
	has := false
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.ReturnStmt); ok {
			has = true
		}
		return !has
	})
	return has
}

func mentions(exprs []ast.Expr, name string) bool {
	has := false
	for _, e := range exprs {
		ast.Inspect(e, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && id.Name == name {
				has = true
			}
			return !has
		})
	}
	return has
}

// collectFieldCalls records the field name of every `x.Field.UnmarshalMsg(bts)` call.
func collectFieldCalls(body ast.Node, called map[string]bool) {
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		if arg, ok := call.Args[0].(*ast.Ident); !ok || arg.Name != "bts" {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "UnmarshalMsg" {
			return true
		}
		x := sel.X
		for {
			switch v := x.(type) {
			case *ast.ParenExpr:
				x = v.X
				continue
			case *ast.UnaryExpr:
				x = v.X
				continue
			}
			break
		}
		if field, ok := x.(*ast.SelectorExpr); ok {
			called[field.Sel.Name] = true
		}
		return true
	})
}

func recvName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	e := fn.Recv.List[0].Type
	if s, ok := e.(*ast.StarExpr); ok {
		e = s.X
	}
	if id, ok := e.(*ast.Ident); ok {
		return id.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}
