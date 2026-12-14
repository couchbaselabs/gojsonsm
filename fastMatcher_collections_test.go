// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Tests of ANY, EVERY and ANY AND EVERY with each kind of SATISFIES body,
// loops inside larger filters, and collection syntax errors.
//
// In the loopRow tables the loop variable is x, the array is xs, and want
// holds the results for ANY, EVERY and ANY AND EVERY. The document also has
// the top-level fields "name":"n1" and "lim":10 (see loopDocument).

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A: the quantifiers with each state of the array.
func TestMatcherLoopBaseline(t *testing.T) {
	zeros := strings.TrimSuffix(strings.Repeat("0,", 10000), ",")
	runLoopRows(t, []loopRow{
		{id: "A1", body: `x = 5`, docs: []loopDoc{
			{label: "all", xs: `[5,5]`, want: "TTT"},
			{label: "some", xs: `[1,5]`, want: "TFF"},
			{label: "none", xs: `[1,2]`, want: "FFF"},
			{label: "one element match", xs: `[5]`, want: "TTT"},
			{label: "one element no match", xs: `[1]`, want: "FFF"},
			{label: "empty", xs: `[]`, want: "FTF"},
			{label: "missing", xs: missingArray, want: "FFF"},
			{label: "number", xs: `5`, want: "FFF"},
			{label: "string", xs: `"5"`, want: "FFF"},
			{label: "object", xs: `{"x":5}`, want: "FFF"},
			{label: "null", xs: `null`, want: "FFF"},
		}},
		{id: "A2", body: `x = 1`, docs: []loopDoc{
			{label: "10001 elements, last matches", xs: "[" + zeros + ",1]", want: "TFF"},
		}},
		{id: "A3", body: `x = 0`, docs: []loopDoc{
			{label: "10001 elements, last fails", xs: "[" + zeros + ",1]", want: "TFF"},
			{label: "10000 elements, all match", xs: "[" + zeros + "]", want: "TTT"},
		}},
	})
}

// B1: comparisons on a scalar element.
func TestMatcherLoopBodyComparisons(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C1 =", body: `x = 5`, docs: allSomeNone(`[5,5]`, `[1,5]`, `[1,2]`)},
		{id: "C2 !=", body: `x != 5`, docs: append(allSomeNone(`[1,2]`, `[1,5]`, `[5,5]`),
			loopDoc{label: "empty", xs: `[]`, want: "FTF"},
			loopDoc{label: "null element", xs: `[null]`, want: "FFF", knownIssue: "null != 5 is true; in N1QL it is NULL, so the element must not satisfy"},
		)},
		{id: "C3 <", body: `x < 5`, docs: allSomeNone(`[1,2]`, `[1,9]`, `[5,9]`)},
		{id: "C4 <=", body: `x <= 5`, docs: allSomeNone(`[5,1]`, `[5,9]`, `[6,9]`)},
		{id: "C5 >", body: `x > 5`, docs: append(allSomeNone(`[6,9]`, `[1,9]`, `[1,5]`),
			loopDoc{label: "strings sort after numbers", xs: `["a","b"]`, want: "TTT", collate: collateSet},
		)},
		{id: "C6 >=", body: `x >= 5`, docs: allSomeNone(`[5,9]`, `[1,5]`, `[1,4]`)},
		{id: "C7 string =", body: `x = "a"`, docs: append(allSomeNone(`["a","a"]`, `["a","b"]`, `["b"]`),
			loopDoc{label: "mixed types", xs: `[1,"a",null]`, want: "TFF"},
		)},
		{id: "C7b float", body: `x > 1.5`, docs: allSomeNone(`[1.6,2]`, `[1.5,2]`, `[1.5,1]`)},
		{id: "C7c bool", body: `x = TRUE`, docs: allSomeNone(`[true]`, `[true,false]`, `[false]`)},
	})
}

// B2: object, nested and array elements.
func TestMatcherLoopBodyElementShapes(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C8 object field", body: `x.v = 1`, docs: append(allSomeNone(`[{"v":1},{"v":1}]`, `[{"v":1},{"v":2}]`, `[{"v":2}]`),
			loopDoc{label: "element without v", xs: `[{"w":1},{"v":1}]`, want: "TFF"},
			loopDoc{label: "scalar elements", xs: `[1,1]`, want: "FFF"},
			loopDoc{label: "v after other keys", xs: `[{"a":[1,{"b":2}],"v":1}]`, want: "TTT"},
		)},
		{id: "C9 nested field", body: `x.a.b = 1`, docs: allSomeNone(`[{"a":{"b":1}}]`, `[{"a":{"b":1}},{"a":{"b":2}}]`, `[{"a":{"b":2}}]`)},
		{id: "C10 element index", body: `x[0] = 1`, docs: append(allSomeNone(`[[1,2],[1]]`, `[[1],[2]]`, `[[2]]`),
			loopDoc{label: "empty element", xs: `[[]]`, want: "FFF"},
		)},
		{id: "C10b index then field", body: `x.items[1].v = 2`, docs: allSomeNone(`[{"items":[{"v":1},{"v":2}]}]`, `[{"items":[{"v":1},{"v":2}]},{"items":[]}]`, `[{"items":[{"v":2}]}]`)},
		{id: "C33 array of arrays", body: `ANY y IN x SATISFIES y = 1 END`, docs: allSomeNone(`[[1],[2,1]]`, `[[1],[2]]`, `[[2]]`)},
	})
}

// B3: NULL, MISSING and EXISTS in the body.
func TestMatcherLoopBodyNullMissing(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C11 IS NULL", body: `x IS NULL`, docs: allSomeNone(`[null,null]`, `[null,1]`, `[1,2]`)},
		{id: "C12 IS NOT NULL", body: `x IS NOT NULL`, docs: allSomeNone(`[1,2]`, `[null,1]`, `[null]`)},
		{id: "C13 field IS MISSING", body: `x.v IS MISSING`, docs: append(allSomeNone(`[{},{}]`, `[{},{"v":1}]`, `[{"v":1}]`),
			loopDoc{label: "v is null", xs: `[{"v":null}]`, want: "FFF"},
		)},
		{id: "C14 field IS NOT MISSING", body: `x.v IS NOT MISSING`, docs: allSomeNone(`[{"v":1},{"v":null}]`, `[{},{"v":1}]`, `[{},{}]`)},
		{id: "C15 EXISTS", body: `EXISTS(x.v)`, docs: allSomeNone(`[{"v":1},{"v":null}]`, `[{},{"v":1}]`, `[{},{}]`)},
		{id: "C16 NOT EXISTS", body: `NOT EXISTS(x.v)`, docs: allSomeNone(`[{},{}]`, `[{},{"v":1}]`, `[{"v":1}]`)},
		{id: "C16b element IS NOT MISSING", body: `x IS NOT MISSING`, docs: []loopDoc{
			{label: "one element", xs: `[1]`, want: "TTT"},
			{label: "empty", xs: `[]`, want: "FTF"},
		}},
		{id: "C16c element IS MISSING", body: `x IS MISSING`, docs: []loopDoc{
			{label: "one element", xs: `[1]`, want: "FFF"},
		}},
	})
}

// B4: functions and math in the body.
func TestMatcherLoopBodyFunctions(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C17 REGEXP_CONTAINS", body: `REGEXP_CONTAINS(x, "^a")`, docs: append(allSomeNone(`["ab","ac"]`, `["ab","b"]`, `["b"]`),
			loopDoc{label: "number elements", xs: `[1,2]`, want: "FFF", collate: collateSet},
		)},
		{id: "C18 math", body: `x + 1 > 5`, docs: allSomeNone(`[5,9]`, `[1,9]`, `[1,2]`)},
		{id: "C19 ABS", body: `ABS(x) = 5`, docs: allSomeNone(`[5,-5]`, `[-5,1]`, `[1]`)},
		{id: "C19b field math", body: `x.price * x.qty > 10`, docs: allSomeNone(`[{"price":5,"qty":3}]`, `[{"price":5,"qty":3},{"price":1,"qty":1}]`, `[{"price":1,"qty":1}]`)},
	})
}

// B5: AND, OR and NOT in the body.
func TestMatcherLoopBodyLogic(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C20 AND", body: `x.a = 1 AND x.b = 2`, docs: append(allSomeNone(`[{"a":1,"b":2}]`, `[{"a":1,"b":2},{"a":1,"b":3}]`, `[{"a":1,"b":3}]`),
			loopDoc{label: "parts true on different elements", xs: `[{"a":1},{"b":2}]`, want: "FFF"},
		)},
		{id: "C21 OR", body: `x.a = 1 OR x.b = 2`, docs: allSomeNone(`[{"a":1},{"b":2}]`, `[{"a":1},{"c":3}]`, `[{"c":3}]`)},
		{id: "C22 NOT", body: `NOT x = 5`, docs: allSomeNone(`[1,2]`, `[1,5]`, `[5]`)},
		{id: "C22b grouped", body: `(x.a = 1 OR x.b = 2) AND x.c = 3`, docs: allSomeNone(`[{"b":2,"c":3}]`, `[{"a":1,"c":3},{"a":1}]`, `[{"a":1}]`)},
	})
}

// B6: bodies that read two values (bookmarks and after-tests).
func TestMatcherLoopBodyTwoValues(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C23 two fields of the element", body: `x.lo < x.hi`, docs: append(allSomeNone(`[{"lo":1,"hi":2}]`, `[{"lo":1,"hi":2},{"lo":3,"hi":2}]`, `[{"lo":3,"hi":2}]`),
			loopDoc{label: "hi missing", xs: `[{"lo":1}]`, want: "FFF"},
			loopDoc{label: "keys reversed", xs: `[{"hi":2,"lo":1}]`, want: "TTT"},
			// the hi of the first element must not be used for the second
			loopDoc{label: "no leak from previous element", xs: `[{"lo":1,"hi":5},{"lo":9}]`, want: "TFF"},
		)},
		{id: "C24 element vs document field", body: `x = name`, docs: append(allSomeNone(`["n1"]`, `["n1","z"]`, `["z"]`),
			loopDoc{label: "empty", xs: `[]`, want: "FTF", knownIssue: "EVERY over an empty array is false when the body reads a document field", issueFor: "EVERY"},
		)},
		{id: "C25 element field vs document field", body: `x.v < lim`, docs: append(allSomeNone(`[{"v":1}]`, `[{"v":1},{"v":20}]`, `[{"v":20}]`),
			loopDoc{label: "empty", xs: `[]`, want: "FTF", knownIssue: "EVERY over an empty array is false when the body reads a document field", issueFor: "EVERY"},
		)},
		{id: "C25b element field vs document field and a constant", body: `x.a = 1 AND x.b = lim`, docs: allSomeNone(`[{"a":1,"b":10}]`, `[{"a":1,"b":10},{"a":1,"b":2}]`, `[{"a":1,"b":2}]`)},
	})

	// the document field after the array, or missing
	runMatchCases(t, []matchCase{
		{filter: `ANY x IN xs SATISFIES x = name END`, doc: `{"xs":["n1"],"name":"n1"}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = name END`, doc: `{"xs":["n1"]}`, want: false},
		{filter: `EVERY x IN xs SATISFIES x.v < lim END`, doc: `{"xs":[{"v":1}],"lim":10}`, want: true},
		{filter: `EVERY x IN xs SATISFIES x.v < lim END`, doc: `{"xs":[{"v":20}],"lim":10}`, want: false},
		{filter: `ANY x IN xs SATISFIES x.a = 1 AND x.b = lim END`, doc: `{"xs":[{"a":1,"b":2}],"lim":2}`, want: true},
	})
}

// B7: collections inside the body.
func TestMatcherLoopBodyNested(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C26 IN", body: `"a" IN x.tags`, docs: allSomeNone(`[{"tags":["a"]},{"tags":["b","a"]}]`, `[{"tags":["a"]},{"tags":["b"]}]`, `[{"tags":["b"]}]`)},
		{id: "C27 NOT IN", body: `"a" NOT IN x.tags`, docs: append(allSomeNone(`[{"tags":["b"]}]`, `[{"tags":["a"]},{"tags":["b"]}]`, `[{"tags":["a"]}]`),
			loopDoc{label: "tags missing", xs: `[{}]`, want: "TTT"},
		)},
		{id: "C28 nested ANY", body: `ANY y IN x.items SATISFIES y = 1 END`, docs: append(allSomeNone(`[{"items":[1]},{"items":[2,1]}]`, `[{"items":[1]},{"items":[2]}]`, `[{"items":[2]}]`),
			loopDoc{label: "items empty", xs: `[{"items":[]}]`, want: "FFF"},
		)},
		{id: "C29 nested EVERY", body: `EVERY y IN x.items SATISFIES y = 1 END`, docs: append(allSomeNone(`[{"items":[1,1]}]`, `[{"items":[1]},{"items":[1,2]}]`, `[{"items":[2]}]`),
			loopDoc{label: "items empty", xs: `[{"items":[]}]`, want: "TTT"},
		)},
		{id: "C30 nested uses outer variable", body: `ANY y IN x.items SATISFIES y = x.k END`, docs: allSomeNone(`[{"k":1,"items":[1]}]`, `[{"k":1,"items":[1]},{"k":2,"items":[1]}]`, `[{"k":2,"items":[1]}]`)},
		{id: "C30b nested ANY AND EVERY", body: `ANY AND EVERY y IN x.items SATISFIES y > 0 END`, docs: allSomeNone(`[{"items":[1,2]}]`, `[{"items":[1]},{"items":[1,-1]}]`, `[{"items":[]}]`)},
	})

	runMatchCases(t, []matchCase{
		{name: "three levels, match", filter: `ANY a IN as SATISFIES ANY b IN a.bs SATISFIES ANY c IN b.cs SATISFIES c = 1 END END END`, doc: `{"as":[{"bs":[{"cs":[2]},{"cs":[1]}]}]}`, want: true},
		{name: "three levels, no match", filter: `ANY a IN as SATISFIES ANY b IN a.bs SATISFIES ANY c IN b.cs SATISFIES c = 1 END END END`, doc: `{"as":[{"bs":[{"cs":[2]}]}]}`, want: false},
	})
}

// B8: constant bodies and bodies that do not use the loop variable.
func TestMatcherLoopBodyConstant(t *testing.T) {
	runLoopRows(t, []loopRow{
		{id: "C31 TRUE", body: `TRUE`, docs: []loopDoc{
			{label: "two elements", xs: `[1,2]`, want: "TTT", knownIssue: "a SATISFIES body of only TRUE never becomes true"},
			{label: "empty", xs: `[]`, want: "FTF"},
		}},
		{id: "C32 FALSE", body: `FALSE`, docs: []loopDoc{
			{label: "two elements", xs: `[1,2]`, want: "FFF"},
			{label: "empty", xs: `[]`, want: "FTF"},
		}},
		{id: "C32b document field", body: `lim = 10`, docs: []loopDoc{
			{label: "two elements", xs: `[1,2]`, want: "TTT"},
			{label: "empty", xs: `[]`, want: "FTF", knownIssue: "EVERY over an empty array is false when the body reads a document field", issueFor: "EVERY"},
		}},
	})

	runMatchCases(t, []matchCase{
		{filter: `ANY x IN xs SATISFIES lim = 10 END`, doc: `{"xs":[1],"lim":10}`, want: true},
		{filter: `ANY x IN xs SATISFIES lim = 10 END`, doc: `{"xs":[1],"lim":9}`, want: false},
	})
}

// C: loops inside larger filters.
func TestMatcherLoopInFilter(t *testing.T) {
	runMatchCases(t, []matchCase{
		// L1, L2: with AND and OR
		{filter: `ANY x IN xs SATISFIES x = 1 END AND lim = 10`, doc: `{"lim":10,"xs":[1]}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = 1 END AND lim = 10`, doc: `{"xs":[1],"lim":10}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = 1 END AND lim = 10`, doc: `{"lim":9,"xs":[1]}`, want: false},
		{filter: `ANY x IN xs SATISFIES x = 1 END OR lim = 10`, doc: `{"xs":[2],"lim":10}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = 1 END OR lim = 10`, doc: `{"xs":[2],"lim":9}`, want: false},

		// L3, L4: NOT ANY and NOT EVERY
		{filter: `NOT ANY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[2]}`, want: true},
		{filter: `NOT ANY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[1]}`, want: false},
		{filter: `NOT ANY x IN xs SATISFIES x = 1 END`, doc: `{}`, want: true},
		{filter: `NOT ANY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[]}`, want: true},
		{filter: `NOT EVERY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[1,2]}`, want: true},
		{filter: `NOT EVERY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[1]}`, want: false},
		{filter: `NOT EVERY x IN xs SATISFIES x = 1 END`, doc: `{}`, want: true},
		{filter: `NOT EVERY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[]}`, want: false},

		// L5: two loops over the same array
		{filter: `ANY x IN xs SATISFIES x = 1 END AND EVERY x IN xs SATISFIES x > 0 END`, doc: `{"xs":[1,2]}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = 1 END AND EVERY x IN xs SATISFIES x > 0 END`, doc: `{"xs":[1,-1]}`, want: false},

		// L6: an index key and a loop on the same array
		{filter: `xs[1] = 2 AND ANY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[1,2]}`, want: true},
		{filter: `xs[1] = 2 AND ANY x IN xs SATISFIES x = 1 END`, doc: `{"xs":[1,3]}`, want: false},

		// L7: loops over two arrays
		{filter: `ANY x IN xs SATISFIES x = 1 END AND ANY y IN ys SATISFIES y = 2 END`, doc: `{"xs":[1],"ys":[2]}`, want: true},
		{filter: `ANY x IN xs SATISFIES x = 1 END AND ANY y IN ys SATISFIES y = 2 END`, doc: `{"xs":[1],"ys":[3]}`, want: false},

		// L8, L9: arrays at nested and indexed paths
		{filter: `ANY x IN a.b.xs SATISFIES x = 1 END`, doc: `{"a":{"b":{"xs":[1]}}}`, want: true},
		{filter: `ANY x IN a.b.xs SATISFIES x = 1 END`, doc: `{"a":{"b":{"xs":[2]}}}`, want: false},
		{filter: `ANY x IN m[0] SATISFIES x = 1 END`, doc: `{"m":[[2,1],[3]]}`, want: true},
		{filter: `ANY x IN m[0] SATISFIES x = 1 END`, doc: `{"m":[[3],[1]]}`, want: false},
		{filter: `ANY x IN xs[0].ys SATISFIES x = 1 END`, doc: `{"xs":[{"ys":[1]}]}`, want: true},

		// L10: an inner loop reuses the outer name; the inner name wins
		{filter: `ANY x IN xs SATISFIES ANY x IN x.items SATISFIES x = 1 END END`, doc: `{"xs":[{"items":[1]}]}`, want: true},
		{filter: `ANY x IN xs SATISFIES ANY x IN x.items SATISFIES x = 1 END END`, doc: `{"xs":[{"items":[2]}]}`, want: false},

		// L11: a loop variable named like a document field; the loop variable wins
		{filter: `ANY name IN xs SATISFIES name = 1 END`, doc: `{"name":5,"xs":[1]}`, want: true},
		{filter: `ANY name IN xs SATISFIES name = 1 END`, doc: `{"name":1,"xs":[2]}`, want: false},

		// L12: IN and NOT IN
		{filter: `5 IN xs`, doc: `{"xs":[1,5]}`, want: true},
		{filter: `5 IN xs`, doc: `{"xs":[]}`, want: false},
		{filter: `"x" IN xs`, doc: `{"xs":"x"}`, want: false},
		{filter: `"x" IN xs`, doc: `{}`, want: false},
		{filter: `"x" NOT IN xs`, doc: `{"xs":["y"]}`, want: true},
		{filter: `"x" NOT IN xs`, doc: `{"xs":["x"]}`, want: false},
		{filter: `"x" NOT IN xs`, doc: `{}`, want: true},
		{filter: `name IN xs`, doc: `{"name":"a","xs":["a"]}`, want: true},
		{filter: `name IN xs`, doc: `{"xs":["a"],"name":"a"}`, want: true},
		{filter: `name IN xs`, doc: `{"xs":["a"],"name":"b"}`, want: false},
	})
}

// D: collection syntax errors and filters that cannot be compiled.
func TestMatcherLoopErrors(t *testing.T) {
	invalid := []string{
		`ANY x IN xs SATISFIES x = 1`,
		`ANY x IN xs x = 1 END`,
		`ANY IN xs SATISFIES x = 1 END`,
		`EVERY x IN SATISFIES x = 1 END`,
		`ANY x IN xs SATISFIES END`,
		`ANY x IN "abc" SATISFIES x = 1 END`,
		`ANY OR EVERY x IN xs SATISFIES x = 1 END`,
		`ANY x xs SATISFIES x = 1 END`,
		`ANY x IN xs SATISFIES x = 1 END END`,
	}
	for _, filter := range invalid {
		matcher, err := GetFilterExpressionMatcher(filter)
		assert.Error(t, err, "filter: %q", filter)
		assert.Nil(t, matcher, "filter: %q", filter)
	}

	// an inner loop over an array outside the element of the outer loop
	for _, q := range loopQuantifiers {
		filter := `ANY x IN xs SATISFIES ` + q + ` y IN other SATISFIES y = x END END`
		_, err := GetFilterExpressionMatcher(filter)
		assert.ErrorIs(t, err, ErrorNestedLoopOutsideElement, "filter: %q", filter)
	}
}
