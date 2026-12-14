// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Tests of the matcher API lifecycle: compiling, reusing a matcher with Reset,
// status flags, several expressions, sharing a MatchDef between goroutines,
// the JSON expression form, compile errors and API misuse.

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// P1.1: GetFilterExpressionMatcher returns a working Matcher.
func TestMatcherAPIGetFilterExpressionMatcher(t *testing.T) {
	matcher, err := GetFilterExpressionMatcher(`a = 1`)
	require.NoError(t, err)
	require.NotNil(t, matcher)

	matched, err := matcher.Match([]byte(`{"a":1}`))
	assert.NoError(t, err)
	assert.True(t, matched)
}

// P1.2: parser -> OutputExpression -> TransformWithError -> NewFastMatcher
// gives the same results as GetFilterExpressionMatcher.
func TestMatcherAPITransformPipeline(t *testing.T) {
	filter := `a = 1 AND b.c > 2`
	docs := []string{`{"a":1,"b":{"c":3}}`, `{"a":1,"b":{"c":2}}`, `{"b":{"c":3}}`}

	var trans Transformer
	def, err := trans.TransformWithError([]Expression{parseExpr(t, filter)})
	require.NoError(t, err)
	fast := NewFastMatcher(def)

	viaHelper, err := GetFilterExpressionMatcher(filter)
	require.NoError(t, err)

	for _, doc := range docs {
		want, err := viaHelper.Match([]byte(doc))
		require.NoError(t, err)
		got, err := fast.Match([]byte(doc))
		require.NoError(t, err)
		assert.Equal(t, want, got, doc)
		viaHelper.Reset()
		fast.Reset()
	}
}

// P1.3: an expression from the JSON form compiles and matches.
func TestMatcherAPIJSONExpression(t *testing.T) {
	expr, err := ParseJsonExpression([]byte(`["equals", ["field", "a"], ["value", 1]]`))
	require.NoError(t, err)

	var trans Transformer
	def, err := trans.TransformWithError([]Expression{expr})
	require.NoError(t, err)
	matcher := NewFastMatcher(def)

	matched, err := matcher.Match([]byte(`{"a":1}`))
	assert.NoError(t, err)
	assert.True(t, matched)

	matcher.Reset()
	matched, err = matcher.Match([]byte(`{"a":2}`))
	assert.NoError(t, err)
	assert.False(t, matched)
}

// N7: invalid JSON expressions return an error.
func TestMatcherAPIJSONExpressionErrors(t *testing.T) {
	for _, input := range []string{`["bogus"]`, `not json`, ``} {
		_, err := ParseJsonExpression([]byte(input))
		assert.Error(t, err, input)
	}
}

// P1.4: with Reset between documents, each result is independent.
func TestMatcherAPIResetReuse(t *testing.T) {
	matcher, err := GetFilterExpressionMatcher(`a = 1 AND ANY x IN xs SATISFIES x = "y" END`)
	require.NoError(t, err)

	docs := []struct {
		doc  string
		want bool
	}{
		{`{"a":1,"xs":["y"]}`, true},
		{`{"a":2,"xs":["y"]}`, false},
		{`{"a":1,"xs":["y"]}`, true},
		{`{"a":1,"xs":["z"]}`, false},
		{`{"xs":["y"],"a":1}`, true},
		{`{}`, false},
	}
	for i := 0; i < 3; i++ {
		for _, d := range docs {
			got, err := matcher.Match([]byte(d.doc))
			require.NoError(t, err)
			assert.Equal(t, d.want, got, d.doc)
			matcher.Reset()
		}
	}
}

// P1.5: comparisons between values of the same type do not set the collate flag.
func TestMatcherAPIStatusSameType(t *testing.T) {
	runMatchCases(t, []matchCase{
		{filter: `a = 1`, doc: `{"a":1}`, want: true, collate: collateClear},
		{filter: `a = "x"`, doc: `{"a":"y"}`, want: false, collate: collateClear},
		{filter: `a > 1.5`, doc: `{"a":2.5}`, want: true, collate: collateClear},
		{filter: `a IS NULL`, doc: `{}`, want: false, collate: collateClear},
	})
}

// N6: Reset must clear the collate flag of the previous document.
func TestMatcherAPIStatusClearedByReset(t *testing.T) {
	skipKnownIssue(t, "Reset() does not clear the collate flag, so it stays set for later documents")

	matcher, err := GetFilterExpressionMatcher(`a > 5`)
	require.NoError(t, err)

	_, status, err := matcher.MatchWithStatus([]byte(`{"a":"x"}`))
	require.NoError(t, err)
	assert.NotZero(t, status&MatcherCollateUsed)

	matcher.Reset()
	_, status, err = matcher.MatchWithStatus([]byte(`{"a":9}`))
	require.NoError(t, err)
	assert.Zero(t, status&MatcherCollateUsed)
}

// P1.6: several expressions in one MatchDef; Match is true when any is true.
func TestMatcherAPIExpressionMatched(t *testing.T) {
	var trans Transformer
	def, err := trans.TransformWithError([]Expression{
		parseExpr(t, `a = 1`),
		parseExpr(t, `b = 2`),
		parseExpr(t, `NOT EXISTS(c)`),
	})
	require.NoError(t, err)
	matcher := NewFastMatcher(def)

	matched, err := matcher.Match([]byte(`{"a":1,"b":3}`))
	require.NoError(t, err)
	assert.True(t, matched)
	assert.True(t, matcher.ExpressionMatched(0))
	assert.False(t, matcher.ExpressionMatched(1))
	assert.True(t, matcher.ExpressionMatched(2))

	matcher.Reset()
	matched, err = matcher.Match([]byte(`{"a":2,"b":3,"c":1}`))
	require.NoError(t, err)
	assert.False(t, matched)
	assert.False(t, matcher.ExpressionMatched(0))
	assert.False(t, matcher.ExpressionMatched(1))
	assert.False(t, matcher.ExpressionMatched(2))
}

// N6: ExpressionMatched for an expression that is only TRUE or only FALSE.
func TestMatcherAPIExpressionMatchedConstant(t *testing.T) {
	skipKnownIssue(t, "ExpressionMatched panics (index -1 / -2) for a TRUE or FALSE expression")

	var trans Transformer
	def, err := trans.TransformWithError([]Expression{parseExpr(t, `a = 1`), TrueExpr{}, FalseExpr{}})
	require.NoError(t, err)
	matcher := NewFastMatcher(def)

	_, err = matcher.Match([]byte(`{"a":2}`))
	require.NoError(t, err)
	require.NotPanics(t, func() {
		assert.True(t, matcher.ExpressionMatched(1))
		assert.False(t, matcher.ExpressionMatched(2))
	})
}

// P1.7: one MatchDef shared by many goroutines, one matcher each.
// Run with -race to check that matching does not write to the MatchDef.
func TestMatcherAPISharedMatchDefConcurrent(t *testing.T) {
	var trans Transformer
	def, err := trans.TransformWithError([]Expression{
		parseExpr(t, `a = 1 AND ANY c IN cs SATISFIES c = "x" END AND p < q`),
	})
	require.NoError(t, err)

	const goroutines, iterations = 8, 500
	var wg sync.WaitGroup
	errs := make(chan string, goroutines*iterations)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			matcher := NewFastMatcher(def)
			for i := 0; i < iterations; i++ {
				doc, want := `{"a":1,"cs":["y","x"],"p":1,"q":2}`, true
				if (i+g)%2 == 0 {
					doc, want = `{"a":1,"cs":["y"],"p":1,"q":2}`, false
				}
				got, err := matcher.Match([]byte(doc))
				matcher.Reset()
				if err != nil || got != want {
					errs <- doc
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	assert.Empty(t, errs)
}

// P1.8: an empty document does not match and is not an error.
func TestMatcherAPIEmptyInput(t *testing.T) {
	matcher, err := GetFilterExpressionMatcher(`a = 1`)
	require.NoError(t, err)
	for _, doc := range [][]byte{nil, []byte("")} {
		matched, err := matcher.Match(doc)
		assert.NoError(t, err)
		assert.False(t, matched)
		matcher.Reset()
	}
}

// N2: errors in the filter are returned by TransformWithError and
// GetFilterExpressionMatcher; Transform panics with the error text.
func TestMatcherAPICompileErrors(t *testing.T) {
	testCases := []struct {
		filter string
		is     error // when set, errors.Is must match
		text   string
	}{
		{`ANY o IN orders SATISFIES ANY t IN tags SATISFIES t = "x" END END`, ErrorNestedLoopOutsideElement, "goes through tags,"},
		{`EVERY o IN obs SATISFIES ANY r IN rx SATISFIES r.med = o END END`, ErrorNestedLoopOutsideElement, "goes through rx,"},
		{`REGEXP_CONTAINS(a, "(")`, nil, "failed to compile RegexExpr"},
	}
	for _, tc := range testCases {
		t.Run(tc.filter, func(t *testing.T) {
			expr := parseExpr(t, tc.filter)

			var trans Transformer
			def, err := trans.TransformWithError([]Expression{expr})
			assert.Nil(t, def)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.text)
			if tc.is != nil {
				assert.ErrorIs(t, err, tc.is)
			}

			matcher, helperErr := GetFilterExpressionMatcher(tc.filter)
			assert.Nil(t, matcher)
			assert.EqualError(t, helperErr, err.Error())

			assert.PanicsWithValue(t, err.Error(), func() {
				var trans Transformer
				trans.Transform([]Expression{expr})
			})
		})
	}
}

// N6: matching again without Reset keeps the answer of the previous document.
// This documents the contract: callers must call Reset between documents.
func TestMatcherAPIMatchWithoutReset(t *testing.T) {
	matcher, err := GetFilterExpressionMatcher(`a = 1`)
	require.NoError(t, err)

	first, err := matcher.Match([]byte(`{"a":1}`))
	require.NoError(t, err)
	assert.True(t, first)

	stale, err := matcher.Match([]byte(`{"a":2}`))
	require.NoError(t, err)
	assert.True(t, stale, "without Reset the previous answer is kept")

	matcher.Reset()
	fresh, err := matcher.Match([]byte(`{"a":2}`))
	require.NoError(t, err)
	assert.False(t, fresh)
}

// N6: invalid arguments.
func TestMatcherAPIMisuse(t *testing.T) {
	var trans Transformer
	def, err := trans.TransformWithError([]Expression{parseExpr(t, `a = 1`), parseExpr(t, `b = 1`)})
	require.NoError(t, err)
	matcher := NewFastMatcher(def)
	_, err = matcher.Match([]byte(`{"a":1}`))
	require.NoError(t, err)

	assert.Panics(t, func() { matcher.ExpressionMatched(2) }, "index past the last expression")
	assert.Panics(t, func() { matcher.ExpressionMatched(-1) }, "negative index")
	assert.Panics(t, func() { NewFastMatcher(nil) }, "nil MatchDef")
}

// N6: a MatchDef with no expressions must not panic when matched.
func TestMatcherAPIEmptyTransform(t *testing.T) {
	skipKnownIssue(t, "Match panics (nil pointer) on a MatchDef made from no expressions")

	var trans Transformer
	def, err := trans.TransformWithError(nil)
	require.NoError(t, err)
	matcher := NewFastMatcher(def)
	require.NotPanics(t, func() {
		matched, err := matcher.Match([]byte(`{}`))
		assert.NoError(t, err)
		assert.False(t, matched)
	})
}
