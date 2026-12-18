// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

import (
	"fmt"
)

// Collection (array) predicates for the filter expression parser, modelled on N1QL:
//
//   ANY v IN arr SATISFIES <expr> END            - at least one element satisfies <expr>
//   EVERY v IN arr SATISFIES <expr> END          - all elements satisfy <expr> (true for an empty array)
//   ANY AND EVERY v IN arr SATISFIES <expr> END  - non-empty, and all elements satisfy <expr>
//   <value> [NOT] IN arr                         - shorthand for [NOT] (ANY v IN arr SATISFIES v = <value> END)
//
// Inside <expr>, the loop variable can be used on its own (v) or as the root of a path (v.a.b, v[0]).
// The parser emits an intermediate feLoopExpr that refers to its variable by name. Once the whole
// expression has been parsed, resolveLoopVariables binds each name to a VariableID and turns the
// feLoopExpr into the AnyInExpr / EveryInExpr / AnyEveryInExpr that the transformer understands.

var ErrorInvalidLoopTarget error = fmt.Errorf("Error: the target of IN must be a field")
var ErrorInvalidLoopVariable error = fmt.Errorf("Error: invalid collection predicate variable name")

type FEInOp struct {
	Not *bool `[ @"NOT" ] "IN"`
}

func (f *FEInOp) isNot() bool {
	return f.Not != nil && *f.Not
}

func (f *FEInOp) String() string {
	if f.isNot() {
		return OperatorNotIn
	}
	return OperatorIn
}

// value IN arr is output as ANY <self> IN arr SATISFIES <self> = value END
func (f *FEInOp) OutputExpression(lhs Expression, field *FEField) (Expression, error) {
	inExpr, err := outputLoopTarget(field)
	if err != nil {
		return nil, err
	}

	var outExpr Expression = feLoopExpr{
		Mode:    LoopTypeAny,
		InExpr:  inExpr,
		SubExpr: EqualsExpr{feLoopSelfRef{}, lhs},
	}
	if f.isNot() {
		outExpr = NotExpr{outExpr}
	}
	return outExpr, nil
}

type FECollectionPredicate struct {
	Any       *bool              `( @"ANY"`
	AndEvery  *bool              `[ "AND" @"EVERY" ]`
	Every     *bool              `| @"EVERY" )`
	Variable  *FEStringType      `@@`
	InField   *FEField           `"IN" @@`
	Satisfies *FEInnerExpression `"SATISFIES" @@ "END"`
}

func (f *FECollectionPredicate) mode() (LoopType, error) {
	if f.Any != nil && *f.Any {
		if f.AndEvery != nil && *f.AndEvery {
			return LoopTypeAnyEvery, nil
		}
		return LoopTypeAny, nil
	} else if f.Every != nil && *f.Every {
		return LoopTypeEvery, nil
	}
	// Do not call f.String() here: String() calls mode(), so that would recurse forever.
	return LoopTypeAny, fmt.Errorf("Invalid FECollectionPredicate: expected ANY, EVERY or ANY AND EVERY")
}

func (f *FECollectionPredicate) String() string {
	var modeStr string
	mode, err := f.mode()
	if err != nil {
		return "?? (FECollectionPredicate)"
	}
	switch mode {
	case LoopTypeAny:
		modeStr = OperatorAny
	case LoopTypeEvery:
		modeStr = OperatorEvery
	case LoopTypeAnyEvery:
		modeStr = OperatorAnyEvery
	}

	if f.Variable == nil || f.InField == nil || f.Satisfies == nil {
		return "?? (FECollectionPredicate)"
	}
	return fmt.Sprintf("%v %v %v %v %v %v %v", modeStr, f.Variable.String(), OperatorIn, f.InField.String(),
		OperatorSatisfies, f.Satisfies.String(), OperatorEnd)
}

func (f *FECollectionPredicate) OutputExpression() (Expression, error) {
	mode, err := f.mode()
	if err != nil {
		return nil, err
	}

	if f.Variable == nil || len(f.Variable.String()) == 0 {
		return nil, ErrorInvalidLoopVariable
	}

	inExpr, err := outputLoopTarget(f.InField)
	if err != nil {
		return nil, err
	}

	if f.Satisfies == nil {
		return nil, fmt.Errorf("Invalid FECollectionPredicate %v", f.String())
	}
	subExpr, err := f.Satisfies.OutputExpression()
	if err != nil {
		return nil, err
	}

	return feLoopExpr{
		Mode:    mode,
		VarName: f.Variable.String(),
		InExpr:  inExpr,
		SubExpr: subExpr,
	}, nil
}

func outputLoopTarget(field *FEField) (FieldExpr, error) {
	if field == nil {
		return FieldExpr{}, ErrorInvalidLoopTarget
	}
	expr, err := field.OutputExpression()
	if err != nil {
		return FieldExpr{}, err
	}
	fieldExpr, ok := expr.(FieldExpr)
	if !ok {
		return FieldExpr{}, ErrorInvalidLoopTarget
	}
	return fieldExpr, nil
}

// feLoopExpr is only produced by the parser and never reaches the transformer;
// resolveLoopVariables replaces it with AnyInExpr / EveryInExpr / AnyEveryInExpr.
type feLoopExpr struct {
	Mode LoopType
	// Name used to refer to the loop variable. Empty for the IN shorthand, whose
	// body refers to the variable through feLoopSelfRef instead.
	VarName string
	InExpr  FieldExpr
	SubExpr Expression
}

func (expr feLoopExpr) String() string {
	exprStr := reindentString(expr.SubExpr.String(), "  ")
	return fmt.Sprintf("%s %s in %s\n%s\nend", expr.Mode, expr.VarName, expr.InExpr, exprStr)
}

// feLoopSelfRef refers to the variable of the innermost enclosing feLoopExpr
type feLoopSelfRef struct{}

func (expr feLoopSelfRef) String() string {
	return "$self"
}

type loopVarScope struct {
	name  string
	varId VariableID
}

type loopVarResolver struct {
	scopes  []loopVarScope
	lastVar VariableID
}

func resolveLoopVariables(expr Expression) (Expression, error) {
	var resolver loopVarResolver
	return resolver.resolve(expr)
}

func (r *loopVarResolver) resolveField(expr FieldExpr) FieldExpr {
	if expr.Root != 0 || len(expr.Path) == 0 {
		return expr
	}

	// Innermost scope wins, so that inner variables shadow outer ones
	for i := len(r.scopes) - 1; i >= 0; i-- {
		if r.scopes[i].name != "" && r.scopes[i].name == expr.Path[0] {
			path := make([]string, len(expr.Path)-1)
			copy(path, expr.Path[1:])
			return FieldExpr{
				Root: r.scopes[i].varId,
				Path: path,
			}
		}
	}
	return expr
}

func (r *loopVarResolver) resolveTwo(lhs, rhs Expression) (Expression, Expression, error) {
	outLhs, err := r.resolve(lhs)
	if err != nil {
		return nil, nil, err
	}
	outRhs, err := r.resolve(rhs)
	if err != nil {
		return nil, nil, err
	}
	return outLhs, outRhs, nil
}

func (r *loopVarResolver) resolveList(exprs []Expression) ([]Expression, error) {
	outExprs := make([]Expression, len(exprs))
	for i, subExpr := range exprs {
		outExpr, err := r.resolve(subExpr)
		if err != nil {
			return nil, err
		}
		outExprs[i] = outExpr
	}
	return outExprs, nil
}

func (r *loopVarResolver) resolveLoop(expr feLoopExpr) (Expression, error) {
	// The array being looped over is evaluated in the enclosing scope
	inExpr := r.resolveField(expr.InExpr)

	r.lastVar++
	varId := r.lastVar
	r.scopes = append(r.scopes, loopVarScope{expr.VarName, varId})
	subExpr, err := r.resolve(expr.SubExpr)
	r.scopes = r.scopes[:len(r.scopes)-1]
	if err != nil {
		return nil, err
	}

	switch expr.Mode {
	case LoopTypeAny:
		return AnyInExpr{varId, inExpr, subExpr}, nil
	case LoopTypeEvery:
		return EveryInExpr{varId, inExpr, subExpr}, nil
	case LoopTypeAnyEvery:
		return AnyEveryInExpr{varId, inExpr, subExpr}, nil
	}
	return nil, fmt.Errorf("Invalid loop mode %v", expr.Mode)
}

func (r *loopVarResolver) resolve(expr Expression) (Expression, error) {
	switch expr := expr.(type) {
	case feLoopExpr:
		return r.resolveLoop(expr)
	case feLoopSelfRef:
		if len(r.scopes) == 0 {
			return nil, fmt.Errorf("Error: loop variable reference outside of a loop")
		}
		return FieldExpr{Root: r.scopes[len(r.scopes)-1].varId}, nil
	case FieldExpr:
		return r.resolveField(expr), nil
	case FuncExpr:
		params, err := r.resolveList(expr.Params)
		if err != nil {
			return nil, err
		}
		return FuncExpr{expr.FuncName, params}, nil
	case NotExpr:
		subExpr, err := r.resolve(expr.SubExpr)
		if err != nil {
			return nil, err
		}
		return NotExpr{subExpr}, nil
	case AndExpr:
		subExprs, err := r.resolveList(expr)
		return AndExpr(subExprs), err
	case OrExpr:
		subExprs, err := r.resolveList(expr)
		return OrExpr(subExprs), err
	case ExistsExpr:
		subExpr, err := r.resolve(expr.SubExpr)
		if err != nil {
			return nil, err
		}
		return ExistsExpr{subExpr}, nil
	case NotExistsExpr:
		subExpr, err := r.resolve(expr.SubExpr)
		if err != nil {
			return nil, err
		}
		return NotExistsExpr{subExpr}, nil
	case EqualsExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return EqualsExpr{lhs, rhs}, err
	case NotEqualsExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return NotEqualsExpr{lhs, rhs}, err
	case LessThanExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return LessThanExpr{lhs, rhs}, err
	case LessEqualsExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return LessEqualsExpr{lhs, rhs}, err
	case GreaterThanExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return GreaterThanExpr{lhs, rhs}, err
	case GreaterEqualsExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return GreaterEqualsExpr{lhs, rhs}, err
	case LikeExpr:
		lhs, rhs, err := r.resolveTwo(expr.Lhs, expr.Rhs)
		return LikeExpr{lhs, rhs}, err
	}
	// Values, regexes, booleans etc. have nothing to resolve
	return expr, nil
}

func expressionHasLoops(expr Expression) bool {
	switch expr := expr.(type) {
	case AnyInExpr, EveryInExpr, AnyEveryInExpr, feLoopExpr:
		return true
	case NotExpr:
		return expressionHasLoops(expr.SubExpr)
	case AndExpr:
		for _, subExpr := range expr {
			if expressionHasLoops(subExpr) {
				return true
			}
		}
	case OrExpr:
		for _, subExpr := range expr {
			if expressionHasLoops(subExpr) {
				return true
			}
		}
	}
	return false
}

// FilterExpressionUsesCollectionOps returns true if the given filter expression uses any of
// ANY / EVERY / ANY AND EVERY ... SATISFIES ... END, or [NOT] IN. Callers can use this to prevent
// such expressions from being used before every consumer of the expression supports them.
func FilterExpressionUsesCollectionOps(expression string) (bool, error) {
	_, fe, err := NewFilterExpressionParser(expression)
	if err != nil {
		return false, err
	}
	expr, err := fe.OutputExpression()
	if err != nil {
		return false, err
	}
	return expressionHasLoops(expr), nil
}
