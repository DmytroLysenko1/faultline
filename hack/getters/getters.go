package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const (
	blankName      = "_"
	trueName       = "true"
	falseName      = "false"
	nilName        = "nil"
	addressPrefix  = "&"
	methodLock     = "Lock"
	methodRLock    = "RLock"
	methodUnlock   = "Unlock"
	methodRUnlock  = "RUnlock"
	methodString   = "String"
	methodUnwrap   = "Unwrap"
	methodErr      = "Err"
	errorTypeName  = "error"
	lockedLength   = 3
	lockPrefixSize = 2
)

func gettersIn(pkg *load.Package, uses []interfaceUse) []getter {
	var found []getter
	for index, file := range pkg.Files {
		if repopath.TestFile(pkg.Names[index]) {
			continue
		}
		found = append(found, fileGetters(pkg, pkg.Names[index], file, uses)...)
	}
	return found
}

func fileGetters(pkg *load.Package, name string, file *ast.File, uses []interfaceUse) []getter {
	var found []getter
	for _, declaration := range file.Decls {
		method, ok := declaration.(*ast.FuncDecl)
		if !ok {
			continue
		}
		if candidate, isGetter := getterOf(pkg, name, method, uses); isGetter {
			found = append(found, candidate)
		}
	}
	return found
}

func getterOf(pkg *load.Package, name string, method *ast.FuncDecl, uses []interfaceUse) (getter, bool) {
	kind, path, ok := shape(method)
	if !ok {
		return getter{}, false
	}
	named, exposed := exposedReceiver(pkg, method, uses)
	if !exposed {
		return getter{}, false
	}
	if kind == kindLocked && sharesState(pkg.Info, method) {
		kind = kindShared
	}
	return getter{
		file:     name,
		receiver: named.Obj().Name(),
		method:   method.Name.Name,
		path:     path,
		kind:     kind,
	}, true
}

func exposedReceiver(pkg *load.Package, method *ast.FuncDecl, uses []interfaceUse) (*types.Named, bool) {
	function, ok := pkg.Info.Defs[method.Name].(*types.Func)
	if !ok || conventional(function) || usedAsInterface(function, uses) {
		return nil, false
	}
	named, isNamed := receiverBase(function).(*types.Named)
	return named, isNamed && named.Obj().Exported()
}

func signatureOf(function *types.Func) *types.Signature {
	return function.Type().(*types.Signature)
}

func receiverBase(function *types.Func) types.Type {
	return baseOf(signatureOf(function).Recv().Type())
}

func baseOf(receiver types.Type) types.Type {
	if pointer, ok := receiver.(*types.Pointer); ok {
		return pointer.Elem()
	}
	return receiver
}

func usedAsInterface(function *types.Func, uses []interfaceUse) bool {
	base := types.TypeString(receiverBase(function), nil)
	return slices.ContainsFunc(uses, func(use interfaceUse) bool {
		return types.TypeString(baseOf(use.concrete), nil) == base && declaresMethod(use.port, function)
	})
}

func declaresMethod(port *types.Interface, function *types.Func) bool {
	for method := range port.Methods() {
		if method.Name() == function.Name() && sameSignature(method, function) {
			return true
		}
	}
	return false
}

func conventional(function *types.Func) bool {
	return slices.ContainsFunc(conventions(), func(port *types.Interface) bool {
		return declaresMethod(port, function)
	})
}

func conventions() []*types.Interface {
	errorType := types.Universe.Lookup(errorTypeName).Type()
	stringType := types.Typ[types.String]
	single := func(name string, result types.Type) *types.Interface {
		results := types.NewTuple(types.NewVar(token.NoPos, nil, "", result))
		signature := types.NewSignatureType(nil, nil, nil, nil, results, false)
		port := types.NewInterfaceType([]*types.Func{types.NewFunc(token.NoPos, nil, name, signature)}, nil)
		port.Complete()
		return port
	}
	return []*types.Interface{
		errorType.Underlying().(*types.Interface),
		single(methodString, stringType),
		single(methodUnwrap, errorType),
		single(methodUnwrap, types.NewSlice(errorType)),
		single(methodErr, errorType),
	}
}

func sameSignature(first, second *types.Func) bool {
	return types.TypeString(withoutReceiver(first), nil) == types.TypeString(withoutReceiver(second), nil)
}

func withoutReceiver(function *types.Func) *types.Signature {
	signature := signatureOf(function)
	return types.NewSignatureType(nil, nil, nil, signature.Params(), signature.Results(), signature.Variadic())
}

func sharesState(info *types.Info, method *ast.FuncDecl) bool {
	returned := method.Body.List[len(method.Body.List)-1].(*ast.ReturnStmt).Results[0]
	switch info.TypeOf(returned).Underlying().(type) {
	case *types.Slice, *types.Map, *types.Pointer:
		return true
	}
	return false
}

func shape(method *ast.FuncDecl) (getterKind, string, bool) {
	receiver, ok := receiverName(method)
	if !ok || !plainSignature(method) {
		return "", "", false
	}
	kind, body := unlocked(method.Body.List, receiver)
	if len(body) != 1 {
		return "", "", false
	}
	path, ok := returnedPath(body[0], receiver)
	return kind, path, ok
}

func receiverName(method *ast.FuncDecl) (string, bool) {
	if method.Recv == nil || method.Body == nil || !method.Name.IsExported() {
		return "", false
	}
	names := method.Recv.List[0].Names
	if len(names) == 0 {
		return "", false
	}
	return names[0].Name, true
}

func plainSignature(method *ast.FuncDecl) bool {
	results := method.Type.Results
	if method.Type.Params.NumFields() != 0 || results.NumFields() == 0 {
		return false
	}
	_, isChan := results.List[0].Type.(*ast.ChanType)
	return !isChan
}

func unlocked(body []ast.Stmt, receiver string) (getterKind, []ast.Stmt) {
	if len(body) == lockedLength && lockPrefix(body[0], body[1], receiver) {
		return kindLocked, body[lockPrefixSize:]
	}
	return kindPlain, body
}

func returnedPath(statement ast.Stmt, receiver string) (string, bool) {
	returned, ok := statement.(*ast.ReturnStmt)
	if !ok || len(returned.Results) == 0 || !constantTail(returned.Results[1:]) {
		return "", false
	}
	return fieldPath(returned.Results[0], receiver)
}

func constantTail(results []ast.Expr) bool {
	return !slices.ContainsFunc(results, notConstant)
}

func notConstant(result ast.Expr) bool {
	switch typed := result.(type) {
	case *ast.BasicLit:
		return false
	case *ast.Ident:
		return !constantIdent(typed.Name)
	}
	return true
}

func constantIdent(name string) bool {
	return slices.Contains([]string{trueName, falseName, nilName}, name)
}

func lockPrefix(first, second ast.Stmt, receiver string) bool {
	lock, isLock := first.(*ast.ExprStmt)
	deferred, isDefer := second.(*ast.DeferStmt)
	if !isLock || !isDefer {
		return false
	}
	return callsOn(lock.X, receiver, []string{methodLock, methodRLock}) &&
		callsOn(deferred.Call, receiver, []string{methodUnlock, methodRUnlock})
}

func callsOn(expression ast.Expr, receiver string, names []string) bool {
	name, ok := methodCallOn(expression, receiver)
	return ok && slices.Contains(names, name)
}

func methodCallOn(expression ast.Expr, receiver string) (string, bool) {
	call, ok := expression.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return "", false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	_, ok = fieldPath(selector.X, receiver)
	return selector.Sel.Name, ok
}

func fieldPath(expression ast.Expr, receiver string) (string, bool) {
	if unary, ok := expression.(*ast.UnaryExpr); ok && unary.Op == token.AND {
		path, isPath := fieldPath(unary.X, receiver)
		return addressPrefix + path, isPath
	}
	selector, ok := expression.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	return selectorPath(selector, receiver)
}

func selectorPath(selector *ast.SelectorExpr, receiver string) (string, bool) {
	if base, isIdent := selector.X.(*ast.Ident); isIdent {
		return base.Name + "." + selector.Sel.Name, base.Name == receiver
	}
	inner, ok := fieldPath(selector.X, receiver)
	if !ok || strings.HasPrefix(inner, addressPrefix) {
		return "", false
	}
	return inner + "." + selector.Sel.Name, true
}
