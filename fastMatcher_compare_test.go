// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Tests of comparison operators with each value type, the order between
// values of different types, NULL / MISSING checks and type mismatches.

import (
	"testing"
)

// P2: each comparison operator with each value type: a match, a non-match
// and, for ordering operators, the boundary.
func TestMatcherCompareOperatorsByType(t *testing.T) {
	runMatchCases(t, []matchCase{
		// int
		{filter: `a = 5`, doc: `{"a":5}`, want: true, collate: collateClear},
		{filter: `a = 5`, doc: `{"a":6}`, want: false, collate: collateClear},
		{filter: `a == 5`, doc: `{"a":5}`, want: true},
		{filter: `a == 5`, doc: `{"a":4}`, want: false},
		{filter: `a != 5`, doc: `{"a":6}`, want: true},
		{filter: `a != 5`, doc: `{"a":5}`, want: false},
		{filter: `a <> 5`, doc: `{"a":6}`, want: true},
		{filter: `a <> 5`, doc: `{"a":5}`, want: false},
		{filter: `a < 5`, doc: `{"a":4}`, want: true},
		{filter: `a < 5`, doc: `{"a":5}`, want: false},
		{filter: `a < 5`, doc: `{"a":6}`, want: false},
		{filter: `a <= 5`, doc: `{"a":5}`, want: true},
		{filter: `a <= 5`, doc: `{"a":4}`, want: true},
		{filter: `a <= 5`, doc: `{"a":6}`, want: false},
		{filter: `a > 5`, doc: `{"a":6}`, want: true},
		{filter: `a > 5`, doc: `{"a":5}`, want: false},
		{filter: `a > 5`, doc: `{"a":4}`, want: false},
		{filter: `a >= 5`, doc: `{"a":5}`, want: true},
		{filter: `a >= 5`, doc: `{"a":6}`, want: true},
		{filter: `a >= 5`, doc: `{"a":4}`, want: false},

		// negative int
		{filter: `a = -5`, doc: `{"a":-5}`, want: true},
		{filter: `a = -5`, doc: `{"a":5}`, want: false},
		{filter: `a < -5`, doc: `{"a":-6}`, want: true},
		{filter: `a < -5`, doc: `{"a":-5}`, want: false},
		{filter: `a >= -5`, doc: `{"a":-5}`, want: true},
		{filter: `a > -5`, doc: `{"a":-6}`, want: false},

		// float
		{filter: `a = 1.5`, doc: `{"a":1.5}`, want: true, collate: collateClear},
		{filter: `a = 1.5`, doc: `{"a":1.25}`, want: false},
		{filter: `a != 1.5`, doc: `{"a":1.25}`, want: true},
		{filter: `a < 1.5`, doc: `{"a":1.49}`, want: true},
		{filter: `a < 1.5`, doc: `{"a":1.5}`, want: false},
		{filter: `a <= 1.5`, doc: `{"a":1.5}`, want: true},
		{filter: `a > 1.5`, doc: `{"a":1.51}`, want: true},
		{filter: `a >= 1.5`, doc: `{"a":1.49}`, want: false},

		// int and float are the same number
		{filter: `a = 1`, doc: `{"a":1.0}`, want: true},
		{filter: `a = 1.0`, doc: `{"a":1}`, want: true},
		{filter: `a < 2`, doc: `{"a":1.99}`, want: true},

		// exponent notation
		{filter: `a = 1.5`, doc: `{"a":15e-1}`, want: true},
		{filter: `a > 100`, doc: `{"a":1e3}`, want: true},
		{filter: `a < 100`, doc: `{"a":1e3}`, want: false},

		// big int: compared exactly, not rounded to a float64
		{filter: `a = 9007199254740993`, doc: `{"a":9007199254740993}`, want: true},
		{filter: `a = 9007199254740993`, doc: `{"a":9007199254740992}`, want: false},
		{filter: `a > 9007199254740992`, doc: `{"a":9007199254740993}`, want: true},

		// string
		{filter: `a = "abc"`, doc: `{"a":"abc"}`, want: true, collate: collateClear},
		{filter: `a = "abc"`, doc: `{"a":"abd"}`, want: false},
		{filter: `a = "abc"`, doc: `{"a":"ABC"}`, want: false},
		{filter: `a = ""`, doc: `{"a":""}`, want: true},
		{filter: `a != "abc"`, doc: `{"a":"abd"}`, want: true},
		{filter: `a <> "abc"`, doc: `{"a":"abc"}`, want: false},
		{filter: `a < "b"`, doc: `{"a":"a"}`, want: true},
		{filter: `a < "b"`, doc: `{"a":"b"}`, want: false},
		{filter: `a <= "b"`, doc: `{"a":"b"}`, want: true},
		{filter: `a > "b"`, doc: `{"a":"ba"}`, want: true},
		{filter: `a >= "b"`, doc: `{"a":"a"}`, want: false},

		// unicode and escaped strings
		{filter: `a = "é"`, doc: `{"a":"é"}`, want: true},
		{filter: `a = "é"`, doc: `{"a":"é"}`, want: true},
		{filter: `a = "日本"`, doc: `{"a":"日本"}`, want: true},
		{filter: `a = "q\"t"`, doc: `{"a":"q\"t"}`, want: true},
		{filter: `a = "q\"t"`, doc: `{"a":"qt"}`, want: false},

		// bool
		{filter: `a = TRUE`, doc: `{"a":true}`, want: true, collate: collateClear},
		{filter: `a = TRUE`, doc: `{"a":false}`, want: false},
		{filter: `a = true`, doc: `{"a":true}`, want: true},
		{filter: `a = FALSE`, doc: `{"a":false}`, want: true},
		{filter: `a = false`, doc: `{"a":true}`, want: false},
		{filter: `a != TRUE`, doc: `{"a":false}`, want: true},
		{filter: `a = TRUE`, doc: `{"a":"true"}`, want: false, collate: collateSet},

		// field compared with field
		{filter: `a = b`, doc: `{"a":1,"b":1}`, want: true},
		{filter: `a = b`, doc: `{"a":1,"b":2}`, want: false},
		{filter: `a < b`, doc: `{"a":"x","b":"y"}`, want: true},

		// value on the left side
		{filter: `5 = a`, doc: `{"a":5}`, want: true},
		{filter: `5 < a`, doc: `{"a":6}`, want: true},
		{filter: `5 < a`, doc: `{"a":4}`, want: false},
	})
}

// P3: values of different types are ordered as in N1QL:
// missing < null < false < true < number < string < array < object.
func TestMatcherCompareAcrossTypes(t *testing.T) {
	runMatchCases(t, []matchCase{
		{filter: `a > 5`, doc: `{"a":"abc"}`, want: true, collate: collateSet},
		{filter: `a > 5`, doc: `{"a":[1]}`, want: true, collate: collateSet},
		{filter: `a > 5`, doc: `{"a":{"b":1}}`, want: true, collate: collateSet},
		{filter: `a > 5`, doc: `{"a":true}`, want: false},
		{filter: `a > 5`, doc: `{"a":null}`, want: false, collate: collateSet},
		{filter: `a < "b"`, doc: `{"a":1}`, want: true},
		{filter: `a < 5`, doc: `{"a":"abc"}`, want: false},

		// a number never equals a value of another type
		{filter: `a = 1`, doc: `{"a":"1"}`, want: false, knownIssue: `a = 1 matches the string "1"`},
		{filter: `a = 1`, doc: `{"a":true}`, want: false, knownIssue: `a = 1 matches true`},
		{filter: `a = "1"`, doc: `{"a":1}`, want: false, knownIssue: `a = "1" matches the number 1`},
		{filter: `a = TRUE`, doc: `{"a":1}`, want: false, knownIssue: `a = TRUE matches the number 1`},
		{filter: `a = FALSE`, doc: `{"a":0}`, want: false, knownIssue: `a = FALSE matches the number 0`},
	})
}

// P4: NULL, MISSING and EXISTS for a value, a null and a missing key.
func TestMatcherCompareNullMissing(t *testing.T) {
	const value, null, missing = `{"a":1}`, `{"a":null}`, `{}`
	rows := []struct {
		filter                  string
		onValue, onNull, onMiss bool
	}{
		{`a IS NULL`, false, true, false},
		{`a IS NOT NULL`, true, false, true},
		{`a IS MISSING`, false, false, true},
		{`a IS NOT MISSING`, true, true, false},
		{`EXISTS(a)`, true, true, false},
		{`NOT EXISTS(a)`, false, false, true},
		{`NOT a IS NULL`, true, false, true},
		{`a.b IS MISSING`, true, true, true},
	}
	var cases []matchCase
	for _, r := range rows {
		cases = append(cases,
			matchCase{filter: r.filter, doc: value, want: r.onValue, collate: collateClear},
			matchCase{filter: r.filter, doc: null, want: r.onNull, collate: collateClear},
			matchCase{filter: r.filter, doc: missing, want: r.onMiss, collate: collateClear},
		)
	}
	cases = append(cases,
		// nested key
		matchCase{filter: `a.b IS NULL`, doc: `{"a":{"b":null}}`, want: true},
		matchCase{filter: `a.b IS MISSING`, doc: `{"a":{"c":1}}`, want: true},
		matchCase{filter: `EXISTS(a.b)`, doc: `{"a":{"b":0}}`, want: true},
		// a missing key passes != and <>, because the compiler turns them into NOT(=)
		matchCase{filter: `a <> "x"`, doc: missing, want: true},
		matchCase{filter: `a != 1`, doc: missing, want: true},
		// a missing or null value fails =
		matchCase{filter: `a = 1`, doc: missing, want: false},
		matchCase{filter: `a = 1`, doc: null, want: false},
		matchCase{filter: `a = NULL`, doc: null, want: false},
	)
	runMatchCases(t, cases)
}

// N4: type mismatches do not match and set the collate flag.
func TestMatcherCompareTypeMismatch(t *testing.T) {
	runMatchCases(t, []matchCase{
		{filter: `REGEXP_CONTAINS(a, "x")`, doc: `{"a":5}`, want: false, collate: collateSet},
		{filter: `SQRT(a) = 3`, doc: `{"a":-9}`, want: false, collate: collateSet},
		{filter: `DATE(d) > DATE("2020-01-01T00:00:00Z")`, doc: `{"d":"bad"}`, want: false, collate: collateSet},
		{filter: `a = 1`, doc: `{"a":null}`, want: false, collate: collateSet},
		{filter: `a = 1`, doc: `{}`, want: false},
		{filter: `a > 5`, doc: `{"a":true}`, want: false},
	})
}
