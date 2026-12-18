// Copyright 2018 Couchbase, Inc. All rights reserved.

package gojsonsm

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

type resolvedFieldRef struct {
	Context *compileContext
	Path    []string
}

func (ref resolvedFieldRef) String() string {
	outStr := "$ROOT"
	if ref.Context != nil {
		outStr = fmt.Sprintf("%s", ref.Context)
	}

	if len(ref.Path) > 0 {
		return outStr + "." + strings.Join(ref.Path, ".")
	}

	return outStr
}

type mergeExpr struct {
	exprs     []Expression
	bucketIDs []BucketID
}

func (expr mergeExpr) String() string {
	if len(expr.exprs) == 0 {
		return "%%ERROR%%"
	} else if len(expr.exprs) == 1 {
		return expr.exprs[0].String()
	} else {
		value := reindentString(expr.exprs[0].String(), "  ")
		for i := 1; i < len(expr.exprs); i++ {
			value += "\nOR\n"
			value += reindentString(expr.exprs[i].String(), "  ")
		}
		return value
	}
}

type compileContext struct {
	Depth int
	Var   VariableID
	Node  *ExecNode
}

func (ctx *compileContext) String() string {
	return fmt.Sprintf("$%d@%d", ctx.Var, ctx.Depth)
}

type Transformer struct {
	SlotIdx   SlotID
	BucketIdx BucketID
	RootExec  *ExecNode
	RootTree  binTree

	ContextStack    []*compileContext
	ActiveBucketIdx BucketID
}

func (t *Transformer) getExecNode(field resolvedFieldRef) *ExecNode {
	node := t.RootExec
	if field.Context != nil {
		node = field.Context.Node
	}

	for _, entry := range field.Path {
		if node.Elems == nil {
			node.Elems = make(map[string]*ExecNode)
		} else if newNode, ok := node.Elems[entry]; ok {
			node = newNode
			continue
		}

		newNode := &ExecNode{}
		node.Elems[entry] = newNode
		node = newNode
	}
	return node
}

func (t *Transformer) storeExecNode(node *ExecNode) SlotID {
	if node.StoreId == 0 {
		node.StoreId = t.newSlot()
	}
	return node.StoreId
}

func (t *Transformer) getAfterNode(node *ExecNode) *AfterNode {
	if node.After == nil {
		node.After = &AfterNode{}
	}

	return node.After
}

func (t *Transformer) newBucket() BucketID {
	newBucketIdx := t.BucketIdx
	t.BucketIdx++

	t.RootTree.data = append(t.RootTree.data, *NewBinTreeNode(
		nodeTypeLeaf,
		int(t.ActiveBucketIdx),
		0,
		0,
	))
	t.ActiveBucketIdx = newBucketIdx
	return newBucketIdx
}

func (t *Transformer) newSlot() SlotID {
	newSlotID := t.SlotIdx
	t.SlotIdx++
	return newSlotID + 1
}

func (t *Transformer) pushContext(varID VariableID, execNode *ExecNode) {
	t.ContextStack = append(t.ContextStack, &compileContext{
		Depth: len(t.ContextStack) + 1,
		Var:   varID,
		Node:  execNode,
	})
}

func (t *Transformer) popContext(execNode *ExecNode) {
	topContext := t.ContextStack[len(t.ContextStack)-1]
	if topContext.Node != execNode {
		panic("unexpected context in the stack")
	}

	t.ContextStack = t.ContextStack[0 : len(t.ContextStack)-1]
}

func (t *Transformer) gatherResolvedFieldRefs(expr Expression) []resolvedFieldRef {
	fieldRefs := fetchExprFieldRefs(expr)

	var resolvedFieldRefs []resolvedFieldRef
	for _, fieldRef := range fieldRefs {
		resolvedFieldRefs = append(resolvedFieldRefs, t.resolveRef(fieldRef))
	}
	return resolvedFieldRefs
}

func (t *Transformer) getContext(varID VariableID) *compileContext {
	if varID == 0 {
		return nil
	}

	for i := len(t.ContextStack) - 1; i >= 0; i-- {
		if t.ContextStack[i].Var == varID {
			return t.ContextStack[i]
		}
	}

	panic("reference to out-of-context variable was encountered")
}

func (t *Transformer) resolveRef(fieldExpr FieldExpr) resolvedFieldRef {
	return resolvedFieldRef{
		Context: t.getContext(fieldExpr.Root),
		Path:    fieldExpr.Path,
	}
}

func (t *Transformer) findFieldRefsBestRoot(fieldRefs []resolvedFieldRef) (resolvedFieldRef, bool) {
	var currentContext *compileContext
	if len(t.ContextStack) > 0 {
		currentContext = t.ContextStack[len(t.ContextStack)-1]
	}

	var contextFields []resolvedFieldRef
	for _, fieldRef := range fieldRefs {
		if fieldRef.Context == currentContext {
			contextFields = append(contextFields, fieldRef)
		}
	}

	if len(contextFields) == 0 {
		return resolvedFieldRef{
			Context: currentContext,
			Path:    []string{},
		}, false
	}

	// Pick the base path as being the longest of all the paths
	basePath := contextFields[0].Path
	for i := 1; i < len(contextFields); i++ {
		if len(contextFields[i].Path) > len(basePath) {
			basePath = contextFields[i].Path
		}
	}

	var commonPath []string

PathLoop:
	for j := 0; j < len(basePath); j++ {
		for i := 0; i < len(contextFields); i++ {
			deepField := contextFields[i]
			if len(deepField.Path) < j || deepField.Path[j] != basePath[j] {
				break PathLoop
			}
		}
		commonPath = append(commonPath, basePath[j])
	}

	needsAfter := len(commonPath) < len(basePath)

	return resolvedFieldRef{
		Context: currentContext,
		Path:    commonPath,
	}, needsAfter
}

type nodeRef struct {
	node  *ExecNode
	after *AfterNode
}

func (ref *nodeRef) AddOp(op OpNode) {
	if ref.node != nil {
		ref.node.Ops = append(ref.node.Ops, op)
	} else if ref.after != nil {
		ref.after.Ops = append(ref.after.Ops, op)
	} else {
		panic("cannot add an op to a null node reference")
	}
}

func (ref *nodeRef) AddLoop(loop LoopNode) {
	// TODO(brett19): This function currently validates that there
	// is only 1 valid possible loop target used depending on which
	// loop type its going into.  Someday we may implement function
	// support which will invalidate this error check.  We do this
	// here to ensure that the error is caught at compilation rather
	// than at match time.

	if ref.node != nil {
		if loop.Target != nil {
			panic("loops must always target the active state")
		}

		ref.node.Loops = append(ref.node.Loops, loop)
	} else if ref.after != nil {
		if _, ok := loop.Target.(SlotRef); !ok {
			panic("after-loops must always target a slot")
		}

		ref.after.Loops = append(ref.after.Loops, loop)
	} else {
		panic("cannot add a loop to a null node reference")
	}
}

func (t *Transformer) pickBaseNode(expr Expression) nodeRef {
	fieldRefs := t.gatherResolvedFieldRefs(expr)
	bestBase, needsAfter := t.findFieldRefsBestRoot(fieldRefs)
	baseNode := t.getExecNode(bestBase)

	if !needsAfter {
		return nodeRef{
			node:  baseNode,
			after: nil,
		}
	}

	afterNode := t.getAfterNode(baseNode)
	return nodeRef{
		node:  nil,
		after: afterNode,
	}
}

func (t *Transformer) makeDataRefRecurse(expr Expression, context nodeRef, isRoot bool) (DataRef, error) {
	switch expr := expr.(type) {
	case FieldExpr:
		resField := t.resolveRef(expr)
		fieldNode := t.getExecNode(resField)
		if context.node == fieldNode {
			if isRoot {
				return nil, nil
			} else {
				return activeLitRef{}, nil
			}
		}

		slot := t.storeExecNode(fieldNode)
		return SlotRef{slot}, nil
	case ValueExpr:
		val := NewFastVal(expr.Value)
		if val.IsString() {
			val, _ = val.ToJsonString()
		}
		val.userDefined = true
		return val, nil
	case RegexExpr:
		regex, err := regexp.Compile(expr.Regex.(string))
		if err != nil {
			return nil, errors.New("failed to compile RegexExpr: " + err.Error())
		}
		val := NewFastVal(regex)
		val.userDefined = true
		return val, nil
	case PcreExpr:
		pcreWrapper, err := MakePcreWrapper(expr.Pcre.(string))
		val := NewFastVal(pcreWrapper)
		val.userDefined = true
		return val, err
	case FuncExpr:
		var params []DataRef

		for _, paramExpr := range expr.Params {
			param, err := t.makeDataRefRecurse(paramExpr, context, false)
			if err != nil {
				return nil, err
			}
			params = append(params, param)
		}

		return FuncRef{
			FuncName: expr.FuncName,
			Params:   params,
		}, nil
	case TimeExpr:
		val, err := GetNewTimeFastVal(expr.Time.(string))
		val.userDefined = true
		return val, err
	}

	return nil, errors.New("unsupported expression in parameter")
}

func (t *Transformer) makeDataRef(expr Expression, context nodeRef) (DataRef, error) {
	return t.makeDataRefRecurse(expr, context, true)
}

func (t *Transformer) transformMergePiece(expr mergeExpr, i int) error {
	if i == len(expr.exprs)-1 {
		expr.bucketIDs[i] = t.ActiveBucketIdx
		return t.transformOne(expr.exprs[i])
	}

	baseBucketIdx := t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].NodeType = nodeTypeNeor

	t.newBucket()
	expr.bucketIDs[i] = t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].Left = int(t.ActiveBucketIdx)
	if err := t.transformOne(expr.exprs[i]); err != nil {
		return err
	}

	t.ActiveBucketIdx = baseBucketIdx
	t.newBucket()
	t.RootTree.data[baseBucketIdx].Right = int(t.ActiveBucketIdx)
	if err := t.transformMergePiece(expr, i+1); err != nil {
		return err
	}

	return nil
}

func (t *Transformer) transformMerge(expr mergeExpr) error {
	return t.transformMergePiece(expr, 0)
}

func (t *Transformer) transformNot(expr NotExpr) error {
	baseBucketIdx := t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].NodeType = nodeTypeNot

	t.newBucket()
	t.RootTree.data[baseBucketIdx].Left = int(t.ActiveBucketIdx)
	if err := t.transformOne(expr.SubExpr); err != nil {
		return err
	}

	return nil
}

func (t *Transformer) transformOr(expr OrExpr) error {
	if len(expr) == 1 {
		return t.transformOne(expr[0])
	}

	baseBucketIdx := t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].NodeType = nodeTypeOr

	t.newBucket()
	t.RootTree.data[baseBucketIdx].Left = int(t.ActiveBucketIdx)
	if err := t.transformOne(expr[0]); err != nil {
		return err
	}

	t.ActiveBucketIdx = baseBucketIdx
	t.newBucket()
	t.RootTree.data[baseBucketIdx].Right = int(t.ActiveBucketIdx)
	if err := t.transformOr(expr[1:]); err != nil {
		return err
	}

	return nil
}

func (t *Transformer) transformAnd(expr AndExpr) error {
	if len(expr) == 1 {
		return t.transformOne(expr[0])
	}

	baseBucketIdx := t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].NodeType = nodeTypeAnd

	t.newBucket()
	t.RootTree.data[baseBucketIdx].Left = int(t.ActiveBucketIdx)
	if err := t.transformOne(expr[0]); err != nil {
		return err
	}

	t.ActiveBucketIdx = baseBucketIdx
	t.newBucket()
	t.RootTree.data[baseBucketIdx].Right = int(t.ActiveBucketIdx)
	if err := t.transformAnd(expr[1:]); err != nil {
		return err
	}

	return nil
}

func (t *Transformer) transformLoop(expr Expression, loopType LoopType, varID VariableID, inExpr, subExpr Expression) error {
	// A nested loop can only go through an array inside the current element of
	// the innermost enclosing loop. The matcher reads the document one time, so
	// it cannot go through another array while it is inside that element.
	// Check this before pickBaseNode: it can pick an AfterNode (for example when
	// the body reads two fields of the outer element), and then the check on
	// baseNode.node below does not see the problem.
	if len(t.ContextStack) > 0 {
		if field, ok := inExpr.(FieldExpr); ok &&
			t.resolveRef(field).Context != t.ContextStack[len(t.ContextStack)-1] {
			return fmt.Errorf("%w. The inner loop goes through %s, which is outside that element",
				ErrorNestedLoopOutsideElement, describeFieldForUser(inExpr))
		}
	}

	baseNode := t.pickBaseNode(expr)

	newNode := &ExecNode{}

	loopTarget, err := t.makeDataRef(inExpr, baseNode)
	if err != nil {
		return err
	}

	// A loop on an ExecNode can only go through the array at that node, and
	// AddLoop panics otherwise. The check above should catch every such case;
	// this keeps it an error if one gets through.
	if baseNode.node != nil && loopTarget != nil {
		return fmt.Errorf("%w. The inner loop goes through %s, which is outside that element",
			ErrorNestedLoopOutsideElement, describeFieldForUser(inExpr))
	}

	baseBucketIdx := t.ActiveBucketIdx
	t.RootTree.data[baseBucketIdx].NodeType = nodeTypeLoop
	t.newBucket()
	t.RootTree.data[baseBucketIdx].Left = int(t.ActiveBucketIdx)
	loopBucketIdx := t.ActiveBucketIdx

	// Push this context to the stack
	t.pushContext(varID, newNode)

	// Transform the loops expression body
	if err := t.transformOne(subExpr); err != nil {
		return err
	}

	// Pop from the context stack
	t.popContext(newNode)

	// The loop is added once its body is transformed so that it knows which slots
	// its body stores into, and can clear them between iterations
	baseNode.AddLoop(LoopNode{
		BucketIdx: loopBucketIdx,
		Mode:      loopType,
		Target:    loopTarget,
		Node:      newNode,
		Slots:     collectExecNodeSlots(newNode, nil),
	})

	return nil
}

func collectExecNodeSlots(node *ExecNode, slots []SlotID) []SlotID {
	if node.StoreId > 0 {
		slots = append(slots, node.StoreId)
	}
	for _, elem := range node.Elems {
		slots = collectExecNodeSlots(elem, slots)
	}
	for _, loop := range node.Loops {
		slots = collectExecNodeSlots(loop.Node, slots)
	}
	if node.After != nil {
		for _, loop := range node.After.Loops {
			slots = collectExecNodeSlots(loop.Node, slots)
		}
	}
	return slots
}

func (t *Transformer) transformAnyIn(expr AnyInExpr) error {
	return t.transformLoop(expr, LoopTypeAny, expr.VarId, expr.InExpr, expr.SubExpr)
}

func (t *Transformer) transformEveryIn(expr EveryInExpr) error {
	return t.transformLoop(expr, LoopTypeEvery, expr.VarId, expr.InExpr, expr.SubExpr)
}

func (t *Transformer) transformAnyEveryIn(expr AnyEveryInExpr) error {
	return t.transformLoop(expr, LoopTypeAnyEvery, expr.VarId, expr.InExpr, expr.SubExpr)
}

func (t *Transformer) transformExists(expr ExistsExpr) error {
	baseNode := t.pickBaseNode(expr)

	lhsDataRef, err := t.makeDataRef(expr.SubExpr, baseNode)
	if err != nil {
		return err
	}

	baseNode.AddOp(OpNode{
		t.ActiveBucketIdx,
		OpTypeExists,
		lhsDataRef,
		nil,
	})

	return nil
}

func (t *Transformer) transformNotExists(expr NotExistsExpr) error {
	return t.transformOne(NotExpr{
		ExistsExpr{
			expr.SubExpr,
		},
	})
}

func (t *Transformer) transformComparison(expr Expression, op OpType, lhs, rhs Expression) error {
	baseNode := t.pickBaseNode(expr)

	lhsRef, err := t.makeDataRef(lhs, baseNode)
	if err != nil {
		return err
	}

	rhsRef, err := t.makeDataRef(rhs, baseNode)
	if err != nil {
		return err
	}

	baseNode.AddOp(OpNode{
		t.ActiveBucketIdx,
		op,
		lhsRef,
		rhsRef,
	})

	return nil
}

func (t *Transformer) transformEquals(expr EqualsExpr) error {
	return t.transformComparison(expr, OpTypeEquals, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformNotEquals(expr NotEqualsExpr) error {
	return t.transformOne(NotExpr{EqualsExpr{expr.Lhs, expr.Rhs}})
}

func (t *Transformer) transformLessThan(expr LessThanExpr) error {
	return t.transformComparison(expr, OpTypeLessThan, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformLessEquals(expr LessEqualsExpr) error {
	return t.transformComparison(expr, OpTypeLessEquals, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformGreaterThan(expr GreaterThanExpr) error {
	return t.transformComparison(expr, OpTypeGreaterThan, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformGreaterEquals(expr GreaterEqualsExpr) error {
	return t.transformComparison(expr, OpTypeGreaterEquals, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformLike(expr LikeExpr) error {
	return t.transformComparison(expr, OpTypeMatches, expr.Lhs, expr.Rhs)
}

func (t *Transformer) transformOne(expr Expression) error {
	switch expr := expr.(type) {
	case mergeExpr:
		return t.transformMerge(expr)
	case AnyInExpr:
		return t.transformAnyIn(expr)
	case EveryInExpr:
		return t.transformEveryIn(expr)
	case AnyEveryInExpr:
		return t.transformAnyEveryIn(expr)
	case NotExpr:
		return t.transformNot(expr)
	case OrExpr:
		return t.transformOr(expr)
	case AndExpr:
		return t.transformAnd(expr)
	case ExistsExpr:
		return t.transformExists(expr)
	case NotExistsExpr:
		return t.transformNotExists(expr)
	case EqualsExpr:
		return t.transformEquals(expr)
	case NotEqualsExpr:
		return t.transformNotEquals(expr)
	case LessThanExpr:
		return t.transformLessThan(expr)
	case LessEqualsExpr:
		return t.transformLessEquals(expr)
	case GreaterThanExpr:
		return t.transformGreaterThan(expr)
	case GreaterEqualsExpr:
		return t.transformGreaterEquals(expr)
	case LikeExpr:
		return t.transformLike(expr)
	}
	return nil
}

var AlwaysTrueIdent = -1
var AlwaysFalseIdent = -2

// describeFieldForUser returns a field path as the user wrote it, for example
// "rx" or "tags[0]". Paths that start at a loop variable keep the $N form.
func describeFieldForUser(expr Expression) string {
	field, ok := expr.(FieldExpr)
	if !ok {
		return fmt.Sprintf("%v", expr)
	}

	var out strings.Builder
	if field.Root != 0 {
		out.WriteString(fmt.Sprintf("$%d", field.Root))
	}
	for _, elem := range field.Path {
		if out.Len() > 0 && !strings.HasPrefix(elem, "[") {
			out.WriteString(".")
		}
		out.WriteString(elem)
	}
	if out.Len() == 0 {
		return "the document"
	}
	return out.String()
}

// Transform compiles the expressions into a MatchDef. It panics when an
// expression cannot be compiled. Use TransformWithError to get an error instead.
func (t *Transformer) Transform(exprs []Expression) *MatchDef {
	def, err := t.TransformWithError(exprs)
	if err != nil {
		panic(err.Error())
	}
	return def
}

// TransformWithError compiles the expressions into a MatchDef. It returns an
// error when an expression cannot be compiled, for example a nested loop that
// goes through an array outside the current element of its outer loop.
func (t *Transformer) TransformWithError(exprs []Expression) (*MatchDef, error) {
	t.RootExec = &ExecNode{}
	t.ContextStack = nil
	t.BucketIdx = 1
	t.ActiveBucketIdx = 0
	t.RootTree = binTree{[]binTreeNode{
		{
			NodeType: nodeTypeLeaf,
		},
	}}

	// This does two things, it 'predefines' true and false values
	// within it, and then addition provides an index to which generated
	// expression contains the bucket index we need for that expression.
	exprBucketIDs := make([]int, len(exprs))

	var genExprs []Expression
	for i, expr := range exprs {
		switch expr.(type) {
		case TrueExpr:
			exprBucketIDs[i] = AlwaysTrueIdent
			continue
		case FalseExpr:
			exprBucketIDs[i] = AlwaysFalseIdent
			continue
		}

		genExprs = append(genExprs, expr)
		exprBucketIDs[i] = len(genExprs) - 1
	}

	if len(genExprs) > 0 {
		mergeExpr := mergeExpr{
			exprs:     genExprs,
			bucketIDs: make([]BucketID, len(exprs)),
		}
		if err := t.transformOne(mergeExpr); err != nil {
			return nil, err
		}

		for i, index := range exprBucketIDs {
			if index >= 0 {
				exprBucketIDs[i] = int(mergeExpr.bucketIDs[index])
			}
		}
	} else {
		t.RootExec = nil
		t.RootTree = binTree{}
		t.BucketIdx = 0
		t.SlotIdx = 0
	}

	if t.RootExec != nil {
		err := t.RootTree.Validate()
		if err != nil {
			panic(err)
		}

		if t.RootTree.NumNodes() != int(t.BucketIdx) {
			panic("bucket count did not match tree size")
		}
	}

	return &MatchDef{
		ParseNode:    t.RootExec,
		MatchTree:    t.RootTree,
		MatchBuckets: exprBucketIDs,
		NumBuckets:   int(t.BucketIdx),
		NumSlots:     int(t.SlotIdx),
	}, nil
}
