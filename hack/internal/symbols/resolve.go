package symbols

import (
	"go/ast"
	"go/types"
)

type Symbol struct {
	Package string
	Owner   string
	Name    string
}

func FuncOf(info *types.Info, identifier *ast.Ident) (*types.Func, bool) {
	function, ok := info.Uses[identifier].(*types.Func)
	if !ok || function.Pkg() == nil {
		return nil, false
	}
	return function.Origin(), true
}

func SymbolOf(function *types.Func) Symbol {
	symbol := Symbol{
		Package: function.Pkg().Path(),
		Name:    function.Name(),
	}
	signature, ok := function.Type().(*types.Signature)
	if !ok || signature.Recv() == nil {
		return symbol
	}
	receiver := signature.Recv().Type()
	if pointer, isPointer := receiver.(*types.Pointer); isPointer {
		receiver = pointer.Elem()
	}
	if named, isNamed := receiver.(*types.Named); isNamed {
		symbol.Owner = named.Obj().Name()
	}
	return symbol
}

func Resolve(info *types.Info, identifier *ast.Ident) (Symbol, bool) {
	function, ok := FuncOf(info, identifier)
	if !ok {
		return Symbol{}, false
	}
	return SymbolOf(function), true
}

func Key(function *types.Func) string {
	return function.Origin().FullName()
}

func ReceiverName(function *ast.FuncDecl) (string, bool) {
	if function.Recv == nil || len(function.Recv.List) == 0 {
		return "", false
	}
	identifier, ok := receiverBase(function.Recv.List[0].Type).(*ast.Ident)
	if !ok {
		return "", false
	}
	return identifier.Name, true
}

func receiverBase(receiver ast.Expr) ast.Expr {
	if star, ok := receiver.(*ast.StarExpr); ok {
		receiver = star.X
	}
	if generic, ok := receiver.(*ast.IndexExpr); ok {
		return generic.X
	}
	return receiver
}
