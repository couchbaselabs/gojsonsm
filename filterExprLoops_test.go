// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

import (
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

var collectionTestDocs = map[string]string{
	// Documents from MB-58534
	"c1": `{"countries":["India","USA","Canada","Mexico"]}`,
	"c2": `{"countries":["USA","Canada","Mexico","India"]}`,
	"c3": `{"countries":["USA","Canada","Mexico"]}`,
	"a1": `{"Id":1011,"Address":[{"Street":"Elm","City":"Topeka"},{"Street":"Main","City":"Los Angeles"}]}`,
	"a2": `{"Id":1021,"Address":[{"Street":"Crescent","City":"London"},{"Street":"Sunset","City":"Los Angeles"}]}`,
	"a3": `{"Id":1031,"Address":[{"Street":"Maple","City":"Calgary"}]}`,
	// Edge cases
	"empty":    `{"countries":[],"Address":[]}`,
	"missing":  `{"other":1}`,
	"notArray": `{"countries":"India","Address":{"City":"Los Angeles"}}`,
	"orders1": `{"primary":"A","orders":[
		{"status":"shipped","sku":"B","items":[{"sku":"A","qty":2},{"sku":"B","qty":0}]},
		{"status":"pending","sku":"C","items":[{"sku":"C","qty":1}]}]}`,
	"orders2": `{"primary":"Z","orders":[{"status":"pending","sku":"X","items":[{"sku":"A","qty":5}]}]}`,
	// The second element has lo but no hi, it must not see the hi of the first element
	"ranges": `{"ranges":[{"hi":5},{"lo":5},{"lo":1,"hi":2}]}`,
	"matrix": `{"matrix":[[1,2],[3,4]]}`,
	// Fields named like the new keywords must keep working
	"keywords": `{"ANY":1,"EVERY":2,"IN":3,"SATISFIES":4,"END":5,"any":6,"end":7}`,
}

func runCollectionExprTest(t *testing.T, expression string, expectedDocs []string) {
	matcher, err := GetFilterExpressionMatcher(expression)
	if !assert.Nil(t, err, expression) {
		return
	}

	var matchedDocs []string
	for docName, doc := range collectionTestDocs {
		matcher.Reset()
		matched, err := matcher.Match([]byte(doc))
		assert.Nil(t, err, expression)
		if matched {
			matchedDocs = append(matchedDocs, docName)
		}
	}

	sort.Strings(matchedDocs)
	sort.Strings(expectedDocs)
	if expectedDocs == nil {
		expectedDocs = []string{}
	}
	if matchedDocs == nil {
		matchedDocs = []string{}
	}
	assert.Equal(t, expectedDocs, matchedDocs, expression)
}

func TestFilterExpressionCollectionMatch(t *testing.T) {
	testCases := []struct {
		expression string
		expected   []string
	}{
		// MB-58534 example 1
		{`ANY c IN countries SATISFIES REGEXP_CONTAINS(c, "India") END`, []string{"c1", "c2"}},
		{`ANY c IN countries SATISFIES c = "India" END`, []string{"c1", "c2"}},
		{`"India" IN countries`, []string{"c1", "c2"}},
		{`"India" NOT IN countries`, []string{"c3", "a1", "a2", "a3", "empty", "missing", "notArray",
			"orders1", "orders2", "ranges", "matrix", "keywords"}},
		// MB-58534 example 2
		{`EVERY a IN Address SATISFIES a.City != "Los Angeles" END`, []string{"a3", "empty"}},
		{`NOT ANY a IN Address SATISFIES a.City = "Los Angeles" END`, []string{"c1", "c2", "c3", "a3", "empty",
			"missing", "notArray", "orders1", "orders2", "ranges", "matrix", "keywords"}},
		{`"Los Angeles" IN Address`, nil},
		// EVERY is true for an empty array, ANY AND EVERY is not
		{`EVERY c IN countries SATISFIES c != "Mexico" END`, []string{"empty"}},
		{`ANY AND EVERY c IN countries SATISFIES c != "Mexico" END`, nil},
		{`ANY AND EVERY c IN countries SATISFIES c != "Brazil" END`, []string{"c1", "c2", "c3"}},
		// Combining collection predicates
		{`ANY c IN countries SATISFIES c == "India" END AND EVERY c IN countries SATISFIES c != "Mexico" END`, nil},
		{`ANY c IN countries SATISFIES c == "India" END AND ANY c IN countries SATISFIES c = "Mexico" END`,
			[]string{"c1", "c2"}},
		{`ANY c IN countries SATISFIES c = "India" END OR Id = 1031`, []string{"c1", "c2", "a3"}},
		{`(ANY c IN countries SATISFIES c = "India" END OR Id = 1031) AND NOT "USA" IN countries`, []string{"a3"}},
		// One predicate has to be satisfied by a single element, separate predicates do not
		{`ANY a IN Address SATISFIES a.Street = "Main" AND a.City = "Los Angeles" END`, []string{"a1"}},
		{`ANY a IN Address SATISFIES a.Street = "Elm" AND a.City = "Los Angeles" END`, nil},
		{`ANY a IN Address SATISFIES a.Street = "Elm" END AND ANY a IN Address SATISFIES a.City = "Los Angeles" END`,
			[]string{"a1"}},
		{`ANY a IN Address SATISFIES a.City = "London" OR a.City = "Calgary" END`, []string{"a2", "a3"}},
		// Index access alongside a loop over the same array
		{`countries[0] = "USA" AND "India" IN countries`, []string{"c2"}},
		{`"Mexico" IN countries AND countries[3] = "Mexico"`, []string{"c1"}},
		// Nested loops, including references to the outer variable
		{`ANY o IN orders SATISFIES o.status = "shipped" AND ANY i IN o.items SATISFIES i.qty = 0 END END`,
			[]string{"orders1"}},
		{`ANY o IN orders SATISFIES ANY i IN o.items SATISFIES i.sku = o.sku END END`, []string{"orders1"}},
		{`EVERY o IN orders SATISFIES ANY AND EVERY i IN o.items SATISFIES i.qty > 0 END END`, []string{"orders2"}},
		{`ANY r IN matrix SATISFIES ANY v IN r SATISFIES v = 4 END END`, []string{"matrix"}},
		{`ANY r IN matrix SATISFIES r[0] = 3 END`, []string{"matrix"}},
		// Inner variables shadow outer ones
		{`ANY o IN orders SATISFIES ANY o IN o.items SATISFIES o.sku = "C" END END`, []string{"orders1"}},
		// Referencing a field outside of the loop
		{`ANY o IN orders SATISFIES o.items[0].sku = primary END`, []string{"orders1"}},
		// Comparing two fields of the same element, and functions of the loop variable
		{`ANY r IN ranges SATISFIES r.lo = r.hi END`, nil},
		{`ANY r IN ranges SATISFIES r.lo < r.hi END`, []string{"ranges"}},
		{`ANY r IN ranges SATISFIES ABS(r.lo - 6) = 1 END`, []string{"ranges"}},
		// Missing fields within elements
		{`EVERY r IN ranges SATISFIES r.lo IS NOT MISSING END`, nil},
		{`ANY r IN ranges SATISFIES r.lo IS MISSING END`, []string{"ranges"}},
		// Missing and non-array targets never satisfy a loop
		{`ANY c IN countries SATISFIES c IS NOT MISSING END`, []string{"c1", "c2", "c3"}},
		{`EVERY c IN countries SATISFIES c != "nothing" END`, []string{"c1", "c2", "c3", "empty"}},
		{`NOT EVERY c IN countries SATISFIES c != "nothing" END`, []string{"a1", "a2", "a3", "missing",
			"notArray", "orders1", "orders2", "ranges", "matrix", "keywords"}},
		// Fields named like the new keywords
		{`ANY = 1`, []string{"keywords"}},
		{"`ANY` = 1 AND `EVERY` = 2 AND `IN` = 3 AND `SATISFIES` = 4 AND `END` = 5", []string{"keywords"}},
		{`any = 6 AND end = 7`, []string{"keywords"}},
		{"ANY k IN `IN` SATISFIES k = 1 END", nil},
	}

	for _, testCase := range testCases {
		runCollectionExprTest(t, testCase.expression, testCase.expected)
	}
}

func runFilterExprMatchTest(t *testing.T, expression string, expectedDocIDs []string) {
	_, fe, err := NewFilterExpressionParser(expression)
	if !assert.Nil(t, err) {
		return
	}
	expr, err := fe.OutputExpression()
	if !assert.Nil(t, err) {
		return
	}
	runExprMatchTest(t, expr, expectedDocIDs)
}

// The filter expression forms must match the same documents as the JSON expression forms
func TestFilterExpressionCollectionMatchesJSONForm(t *testing.T) {
	runFilterExprMatchTest(t, `"cillum" IN tags`, []string{
		"5b47eb0936ff92a567a0307e",
		"5b47eb09ffac5a6ce37042e7",
		"5b47eb095c3ad73b9925f7f8",
	})
	runFilterExprMatchTest(t, `ANY n IN nestedArray SATISFIES ANY m IN n SATISFIES m = "g" END END`, []string{
		"5b47eb0936ff92a567a0307e",
	})
	runFilterExprMatchTest(t, `ANY n IN nestedArray SATISFIES ANY m IN n SATISFIES m = "z" END END`, []string{})
	runFilterExprMatchTest(t, `EVERY a IN testArray SATISFIES a = "jewels" END`, []string{
		"5b47eb0936ff92a567a0307e",
		"5b47eb09ffac5a6ce37042e7",
	})
	runFilterExprMatchTest(t, `ANY AND EVERY a IN testArray SATISFIES a = "jewels" END`, []string{
		"5b47eb0936ff92a567a0307e",
	})
	runFilterExprMatchTest(t, `ANY f IN friends SATISFIES f.id = index END`, []string{
		"5b47eb0936ff92a567a0307e",
		"5b47eb096b1d911c0b9492fb",
		"5b47eb0950e9076fc0aecd52",
	})
}

// The parser wraps single terms in single element OR / AND expressions
func unwrapSingleExpr(expr Expression) Expression {
	for {
		switch e := expr.(type) {
		case OrExpr:
			if len(e) != 1 {
				return expr
			}
			expr = e[0]
		case AndExpr:
			if len(e) != 1 {
				return expr
			}
			expr = e[0]
		default:
			return expr
		}
	}
}

func TestFilterExpressionCollectionOutput(t *testing.T) {
	assert := assert.New(t)

	_, fe, err := NewFilterExpressionParser(
		`ANY o IN orders SATISFIES o.status = "shipped" AND EVERY i IN o.items SATISFIES i.qty > o.min END END`)
	assert.Nil(err)
	expr, err := fe.OutputExpression()
	assert.Nil(err)
	assert.Equal(AnyInExpr{
		VarId:  1,
		InExpr: FieldExpr{0, []string{"orders"}},
		SubExpr: OrExpr{AndExpr{
			EqualsExpr{FieldExpr{1, []string{"status"}}, ValueExpr{"shipped"}},
			EveryInExpr{
				VarId:  2,
				InExpr: FieldExpr{1, []string{"items"}},
				SubExpr: OrExpr{AndExpr{
					GreaterThanExpr{FieldExpr{2, []string{"qty"}}, FieldExpr{1, []string{"min"}}},
				}},
			},
		}},
	}, unwrapSingleExpr(expr))

	_, fe, err = NewFilterExpressionParser(`"a" NOT IN arr`)
	assert.Nil(err)
	expr, err = fe.OutputExpression()
	assert.Nil(err)
	assert.Equal(NotExpr{AnyInExpr{
		VarId:   1,
		InExpr:  FieldExpr{0, []string{"arr"}},
		SubExpr: EqualsExpr{FieldExpr{Root: 1}, ValueExpr{"a"}},
	}}, unwrapSingleExpr(expr))

	// Loop variables can be used as the root of paths with array indexes
	_, fe, err = NewFilterExpressionParser(`ANY a IN arr SATISFIES a[1].b = 1 END`)
	assert.Nil(err)
	expr, err = fe.OutputExpression()
	assert.Nil(err)
	assert.True(strings.Contains(expr.String(), "$1.[1].b"), expr.String())
}

func TestFilterExpressionCollectionParseErrors(t *testing.T) {
	assert := assert.New(t)

	invalidExpressions := []string{
		// END is required, otherwise it is ambiguous where the loop body ends
		`ANY c IN countries SATISFIES c = "India"`,
		`ANY c IN countries SATISFIES c = "India" OR id = 4`,
		`ANY c IN countries c = "India" END`,
		`ANY c countries SATISFIES c = "India" END`,
		`ANY IN countries SATISFIES TRUE END`,
		`ANY 1 IN countries SATISFIES TRUE END`,
		`EVERY AND ANY c IN countries SATISFIES c = "India" END`,
		`ANY c IN -countries SATISFIES c = 1 END`,
		`ANY c IN countries SATISFIES END`,
		`"India" IN "India"`,
		`"India" IN`,
	}
	for _, expression := range invalidExpressions {
		_, err := GetFilterExpressionMatcher(expression)
		assert.NotNil(err, expression)
	}
}

func TestFilterExpressionUsesCollectionOps(t *testing.T) {
	assert := assert.New(t)

	testCases := map[string]bool{
		`ANY c IN countries SATISFIES c = "India" END`:                      true,
		`EVERY c IN countries SATISFIES c = "India" END`:                    true,
		`ANY AND EVERY c IN countries SATISFIES c = "India" END`:            true,
		`"India" IN countries`:                                              true,
		`a = 1 AND NOT "India" NOT IN countries`:                            true,
		`a = 1 OR (b = 2 AND EVERY c IN countries SATISFIES c = "x" END)`:   true,
		`countries[0] = "India"`:                                            false,
		`REGEXP_CONTAINS(META().id, "ANY") AND name = "IN EVERY SATISFIES"`: false,
		"`ANY` = 1": false,
	}
	for expression, expected := range testCases {
		uses, err := FilterExpressionUsesCollectionOps(expression)
		assert.Nil(err, expression)
		assert.Equal(expected, uses, expression)
	}

	_, err := FilterExpressionUsesCollectionOps(`ANY c IN countries SATISFIES c = 1`)
	assert.NotNil(err)
}

func TestFilterExpressionNestedLoopOutsideElement(t *testing.T) {
	assert := assert.New(t)

	// The inner loop goes through an array that is not inside the current
	// element of the outer loop. This must be an error, not a panic.
	testCases := map[string]string{
		`EVERY o IN observations SATISFIES ANY r IN rx SATISFIES r.med = o END END`: "rx",
		`ANY r IN rx SATISFIES ANY o IN observations SATISFIES r.obs = o END END`:   "observations",
		`ANY o IN orders SATISFIES ANY t IN tags SATISFIES t = "x" END END`:         "tags",
		`ANY o IN orders SATISFIES ANY t IN tags[0] SATISFIES t = "x" END END`:      "tags[0]",
		// The body reads two fields of the outer element, so the inner loop is
		// placed on an after-node. It must still return the error.
		`ANY o IN orders SATISFIES ANY t IN tags SATISFIES t = o.a AND t = o.b END END`:    "tags",
		`EVERY o IN orders SATISFIES EVERY t IN tags SATISFIES t = o.a OR t = o.b END END`: "tags",
		`ANY o IN orders SATISFIES ANY t IN tags SATISFIES t = o.a AND t = o END END`:      "tags",
		// Three levels: the innermost loop goes through an array of the outermost
		// element, which is outside the current element of the middle loop
		`ANY a IN as SATISFIES ANY b IN a.bs SATISFIES ANY c IN a.cs SATISFIES c = b END END END`: "$1.cs",
	}
	for expression, target := range testCases {
		var err error
		assert.NotPanics(func() {
			_, err = GetFilterExpressionMatcher(expression)
		}, expression)
		if assert.NotNil(err, expression) {
			assert.ErrorIs(err, ErrorNestedLoopOutsideElement, expression)
			assert.Contains(err.Error(), "goes through "+target+",", expression)
		}
	}

	// A nested loop over an array inside the outer element still compiles
	for _, expression := range []string{
		`ANY o IN orders SATISFIES ANY i IN o.items SATISFIES i.sku = o.sku END END`,
		// The body reads two fields of the outer element: the inner loop uses an
		// after-node, and its array is inside the outer element
		`ANY o IN orders SATISFIES ANY i IN o.items SATISFIES i = o.a AND i = o.b END END`,
		`ANY a IN as SATISFIES ANY b IN a.bs SATISFIES ANY c IN b.cs SATISFIES c = b.v END END END`,
		`ANY x IN xs SATISFIES ANY y IN x SATISFIES y = 1 END END`,
	} {
		_, err := GetFilterExpressionMatcher(expression)
		assert.Nil(err, expression)
	}

	// Results for the after-node case with the array inside the outer element
	matcher, err := GetFilterExpressionMatcher(`ANY o IN orders SATISFIES ANY i IN o.items SATISFIES i = o.a AND i = o.b END END`)
	if assert.Nil(err) {
		for doc, want := range map[string]bool{
			`{"orders":[{"a":"x","b":"x","items":["x"]}]}`:                                 true,
			`{"orders":[{"items":["x"],"a":"x","b":"x"}]}`:                                 true,
			`{"orders":[{"a":"x","b":"y","items":["x","y"]}]}`:                             false,
			`{"orders":[{"a":"q","b":"q","items":["x"]},{"a":"x","b":"x","items":["x"]}]}`: true,
		} {
			matcher.Reset()
			got, err := matcher.Match([]byte(doc))
			assert.Nil(err, doc)
			assert.Equal(want, got, doc)
		}
	}
}

func TestTransformNestedLoopOutsideElement(t *testing.T) {
	assert := assert.New(t)

	_, fe, err := NewFilterExpressionParser(`ANY o IN orders SATISFIES ANY t IN tags SATISFIES t = "x" END END`)
	assert.Nil(err)
	expr, err := fe.OutputExpression()
	assert.Nil(err)

	// TransformWithError returns the error
	var trans Transformer
	def, err := trans.TransformWithError([]Expression{expr})
	assert.Nil(def)
	assert.ErrorIs(err, ErrorNestedLoopOutsideElement)

	// Transform keeps its old behavior for existing callers: it panics with the error text
	assert.PanicsWithValue(err.Error(), func() {
		var trans Transformer
		trans.Transform([]Expression{expr})
	})
}

// A predicate with no mode set (none of ANY, EVERY, ANY AND EVERY) cannot come
// from the parser, but the type is exported. String and OutputExpression must
// report it instead of recursing between String() and mode().
func TestFilterExpressionCollectionPredicateNoMode(t *testing.T) {
	assert := assert.New(t)

	var zero FECollectionPredicate
	assert.Equal("?? (FECollectionPredicate)", zero.String())
	expr, err := zero.OutputExpression()
	assert.Nil(expr)
	assert.EqualError(err, "Invalid FECollectionPredicate: expected ANY, EVERY or ANY AND EVERY")

	notSet := false
	withFalse := FECollectionPredicate{Any: &notSet, Every: &notSet}
	assert.Equal("?? (FECollectionPredicate)", withFalse.String())
	_, err = withFalse.OutputExpression()
	assert.Error(err)
}

// Inside an array element, a loop that never ran (its array is missing or is not
// an array) is false, and the loops nested inside it must not change that. A NOT
// around an inner loop that also never ran must not make the outer one true.
func TestFilterExpressionUnvisitedNestedLoopInElement(t *testing.T) {
	assert := assert.New(t)

	cases := []struct {
		expression string
		docs       map[string]bool
	}{
		{`ANY x IN xs SATISFIES ANY y IN x.ys SATISFIES NOT ANY z IN y.zs SATISFIES z = 1 END END END`, map[string]bool{
			`{"xs":[{}]}`:                           false,
			`{"xs":[{"ys":5}]}`:                     false,
			`{"xs":[{"ys":[]}]}`:                    false,
			`{"xs":[{"ys":[{}]}]}`:                  true,
			`{"xs":[{"ys":[{"zs":[1]}]}]}`:          false,
			`{"xs":[{"ys":[{"zs":[2]}]}]}`:          true,
			`{"xs":[{},{"ys":[{"zs":[2]}]}]}`:       true,
			`{"xs":[{"ys":[{"zs":[2]}]}, {}]}`:      true,
			`{"xs":[{"ys":5},{"ys":[{"zs":[1]}]}]}`: false,
		}},
		{`ANY x IN xs SATISFIES ANY y IN x.ys SATISFIES NOT EVERY z IN y.zs SATISFIES z = 1 END END END`, map[string]bool{
			`{"xs":[{}]}`:                  false,
			`{"xs":[{"ys":5}]}`:            false,
			`{"xs":[{"ys":[{}]}]}`:         true,
			`{"xs":[{"ys":[{"zs":[1]}]}]}`: false,
			`{"xs":[{"ys":[{"zs":[2]}]}]}`: true,
		}},
		{`EVERY x IN xs SATISFIES ANY y IN x.ys SATISFIES NOT ANY z IN y.zs SATISFIES z = 1 END END END`, map[string]bool{
			`{"xs":[{}]}`:                      false,
			`{"xs":[{"ys":[{}]}]}`:             true,
			`{"xs":[{"ys":[{}]},{}]}`:          false,
			`{"xs":[{"ys":[{}]},{"ys":[{}]}]}`: true,
		}},
	}

	for _, c := range cases {
		matcher, err := GetFilterExpressionMatcher(c.expression)
		if !assert.Nil(err, c.expression) {
			continue
		}
		for doc, want := range c.docs {
			matcher.Reset()
			got, err := matcher.Match([]byte(doc))
			assert.Nil(err, doc)
			assert.Equal(want, got, "%s on %s", c.expression, doc)
		}
	}
}
