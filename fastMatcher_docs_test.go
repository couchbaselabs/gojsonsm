// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Tests of document shapes (formatting, nesting, duplicate keys, roots that
// are not objects), malformed documents and filter syntax errors.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// P10: valid documents of different shapes.
func TestMatcherDocShapes(t *testing.T) {
	deepUnused := strings.Repeat(`{"x":`, 5000) + "1" + strings.Repeat("}", 5000)
	bigArray := "[" + strings.TrimSuffix(strings.Repeat(`{"k":"v","n":[1,2,3]},`, 20000), ",") + "]"

	runMatchCases(t, []matchCase{
		// formatting
		{name: "pretty printed", filter: `a = 1 AND b.c = "x"`, doc: "{\n\t\"a\" : 1,\n\t\"b\": {\n\t\t\"c\" :\"x\"\n\t}\n}\n", want: true},
		{name: "spaces everywhere", filter: `a[1] = 2`, doc: `  {  "a"  :  [ 1 , 2 ]  }  `, want: true},
		{name: "CRLF line ends", filter: `a = 1`, doc: "{\r\n\"a\":1\r\n}", want: true},

		// unused parts of the document are skipped
		{name: "5000 levels deep unused key", filter: `a = 1`, doc: `{"z":` + deepUnused + `,"a":1}`, want: true},
		{name: "20000-element unused array", filter: `a = 1`, doc: `{"z":` + bigArray + `,"a":1}`, want: true},
		{name: "unused strings with braces", filter: `a = 1`, doc: `{"z":"}{][\"","a":1}`, want: true},

		// keys
		{name: "unicode key", filter: "`名前` = \"x\"", doc: `{"名前":"x"}`, want: true},
		{name: "escaped unicode key", filter: "`é` = 1", doc: `{"é":1}`, want: true},
		{name: "empty key", filter: "`` = 1", doc: `{"":1}`, want: true},
		{name: "keyword-like key", filter: "`AND` = 1", doc: `{"AND":1}`, want: true},

		// duplicate keys: the first one decides
		{name: "duplicate key, first matches", filter: `a = 1`, doc: `{"a":1,"a":2}`, want: true},
		{name: "duplicate key, second matches", filter: `a = 1`, doc: `{"a":2,"a":1}`, want: false},

		// the root is not an object
		{filter: `a = 1`, doc: `[1]`, want: false},
		{filter: `a = 1`, doc: `[{"a":1}]`, want: false},
		{filter: `a = 1`, doc: `1`, want: false},
		{filter: `a = 1`, doc: `"s"`, want: false},
		{filter: `a = 1`, doc: `null`, want: false},
		{filter: `a = 1`, doc: `true`, want: false},
		{filter: `NOT EXISTS(a)`, doc: `[1]`, want: true},

		// empty object and empty values
		{filter: `a = 1`, doc: `{}`, want: false},
		{filter: `a IS MISSING`, doc: `{}`, want: true},
		{filter: `a = ""`, doc: `{"a":""}`, want: true},
		{filter: `EXISTS(a)`, doc: `{"a":{}}`, want: true},
		{filter: `EXISTS(a)`, doc: `{"a":[1]}`, want: true},
		{filter: `EXISTS(a)`, doc: `{"a":[]}`, want: true, knownIssue: "an empty array is treated as missing"},
		{filter: `a IS NOT MISSING`, doc: `{"a":[]}`, want: true, knownIssue: "an empty array is treated as missing"},
		{filter: `NOT EXISTS(a)`, doc: `{"a":[]}`, want: false, knownIssue: "an empty array is treated as missing"},
		{filter: `a IS NOT NULL`, doc: `{"a":[]}`, want: true},

		// very large numbers
		{filter: `a > 1`, doc: `{"a":1e400}`, want: true},
		{filter: `a > 1`, doc: `{"a":-1e400}`, want: false},
		{filter: `a > 1`, doc: `{"a":99999999999999999999999}`, want: true},
	})
}

// N3: malformed documents.
func TestMatcherDocMalformed(t *testing.T) {
	runMatchCases(t, []matchCase{
		// rejected by the tokenizer
		{filter: `a = 1`, doc: `{'a':1}`, wantErr: true},
		{filter: `a = 1`, doc: `{a:1}`, wantErr: true},
		{filter: `a = 1`, doc: `{"a":+1}`, wantErr: true},
		{filter: `a = 1`, doc: `{"a":1.}`, wantErr: true},
		{filter: `a = 1`, doc: "\xef\xbb\xbf{\"a\":1}", wantErr: true},

		// the first document decides; the matcher does not read a second one
		{filter: `a = 1`, doc: `{"a":2} {"a":1}`, want: false},

		// known issues: these must be errors, and must never panic
		{filter: `a = 1`, doc: `{"a":01}`, wantErr: true, knownIssue: "a leading zero is accepted"},
		{filter: `a = 1`, doc: `{"a":1`, wantErr: true, knownIssue: "a truncated document can match"},
		{filter: `a = 1`, doc: `{"a":1,}`, wantErr: true, knownIssue: "a trailing comma is accepted"},
		{filter: `a = 1`, doc: `{"a":1}garbage`, wantErr: true, knownIssue: "data after the document is ignored"},
		{filter: `b = 1`, doc: `{"a":1,"b":`, wantErr: true, knownIssue: "a truncated value at a key on the filter panics"},
		{filter: `a = 1`, doc: ` `, want: false, knownIssue: "a document of only white space panics"},
		{filter: `a = 1`, doc: "\n\t", want: false, knownIssue: "a document of only white space panics"},
	})
}

// N1: filter syntax errors are returned by GetFilterExpressionMatcher.
func TestMatcherFilterSyntaxErrors(t *testing.T) {
	invalid := []string{
		``,
		`a`,
		`a =`,
		`= 1`,
		`a = 1 AND`,
		`a = 1 OR`,
		`AND a = 1`,
		`(a = 1`,
		`a = 1)`,
		`((a = 1)`,
		`a = 1 b = 2`,
		`a = 1 XOR b = 2`,
		`FOO(a) = 1`,
		`ABS() = 1`,
		`POW(a) = 1`,
		`a IS 5`,
		`a IS`,
		`a[-1] = 1`,
		`a[] = 1`,
		`a[x] = 1`,
		`a = "unterminated`,
		`EXISTS a`,
		`EXISTS()`,
		`REGEXP_CONTAINS(a)`,
		`a.`,
		`.a = 1`,
	}
	for _, filter := range invalid {
		matcher, err := GetFilterExpressionMatcher(filter)
		assert.Error(t, err, "filter: %q", filter)
		assert.Nil(t, matcher, "filter: %q", filter)
	}

	// The two characters of an operator are separate tokens, so a space
	// between them is accepted: "= =" is "==" and "< =" is "<=".
	t.Run("operator with a space inside", func(t *testing.T) {
		runMatchCases(t, []matchCase{
			{filter: `a = = 1`, doc: `{"a":1}`, want: true},
			{filter: `a < = 1`, doc: `{"a":1}`, want: true},
			{filter: `a < = 1`, doc: `{"a":2}`, want: false},
		})
	})

	// Single quotes start a string in N1QL
	t.Run("single-quoted string", func(t *testing.T) {
		runMatchCases(t, []matchCase{
			{filter: `a = 'x'`, doc: `{"a":"x"}`, want: true, knownIssue: "a single-quoted string is read as a field name"},
		})
	})
}
