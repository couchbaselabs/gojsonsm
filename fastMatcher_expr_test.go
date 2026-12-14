// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Tests of field paths, logic (AND, OR, NOT, TRUE, FALSE), tests that read
// two values from the document, math operators and functions.

import (
	"strings"
	"testing"
)

// P5: field paths.
func TestMatcherExprFieldPaths(t *testing.T) {
	deepPath := strings.TrimSuffix(strings.Repeat("x.", 200), ".")
	deepDoc := strings.Repeat(`{"x":`, 200) + "1" + strings.Repeat("}", 200)

	runMatchCases(t, []matchCase{
		{filter: `a.b.c = 1`, doc: `{"a":{"b":{"c":1}}}`, want: true},
		{filter: `a.b.c = 1`, doc: `{"a":{"b":1}}`, want: false},
		{filter: `a.b.c = 1`, doc: `{"a":[{"b":{"c":1}}]}`, want: false},
		{filter: `a.b.c = 1`, doc: `{"a":{"x":{"c":1}}}`, want: false},

		// a key with a dot or a space, in backticks
		{filter: "`a.b` = 1", doc: `{"a.b":1}`, want: true},
		{filter: "`a.b` = 1", doc: `{"a":{"b":1}}`, want: false},
		{filter: "`first name` = \"x\"", doc: `{"first name":"x"}`, want: true},
		{filter: "a.`b.c` = 1", doc: `{"a":{"b.c":1}}`, want: true},

		// array index
		{filter: `a[0] = 1`, doc: `{"a":[1,2]}`, want: true},
		{filter: `a[1] = 2`, doc: `{"a":[1,2]}`, want: true},
		{filter: `a[1] = 2`, doc: `{"a":[1]}`, want: false},
		{filter: `a[1] = 2`, doc: `{"a":{"1":2}}`, want: false},
		{filter: `a[1] = 2`, doc: `{"a":2}`, want: false},
		{filter: `a[0][1] = 2`, doc: `{"a":[[1,2]]}`, want: true},
		{filter: `a[0].b = 1`, doc: `{"a":[{"b":1}]}`, want: true},
		{filter: `a[1].b = 1`, doc: `{"a":[{"b":1},{"b":2}]}`, want: false},
		{filter: `a.b[2] = "z"`, doc: `{"a":{"b":["x","y","z"]}}`, want: true},

		// META() is an ordinary key name for the matcher
		{filter: `META().id = "k"`, doc: `{"META()":{"id":"k"}}`, want: true},
		{filter: `META().id = "k"`, doc: `{"id":"k"}`, want: false},

		// 200 levels deep
		{name: "path 200 levels deep", filter: deepPath + ` = 1`, doc: deepDoc, want: true},

		// the same key in different places
		{filter: `a = 1 AND b.a = 2`, doc: `{"a":1,"b":{"a":2}}`, want: true},
		{filter: `b.a = 1`, doc: `{"a":1,"b":{"a":2}}`, want: false},
	})
}

// P6: AND, OR, NOT, TRUE and FALSE.
func TestMatcherExprLogic(t *testing.T) {
	runMatchCases(t, []matchCase{
		// truth tables
		{filter: `a = 1 AND b = 1`, doc: `{"a":1,"b":1}`, want: true},
		{filter: `a = 1 AND b = 1`, doc: `{"a":1,"b":2}`, want: false},
		{filter: `a = 1 AND b = 1`, doc: `{"a":2,"b":1}`, want: false},
		{filter: `a = 1 AND b = 1`, doc: `{"a":2,"b":2}`, want: false},
		{filter: `a = 1 OR b = 1`, doc: `{"a":1,"b":1}`, want: true},
		{filter: `a = 1 OR b = 1`, doc: `{"a":1,"b":2}`, want: true},
		{filter: `a = 1 OR b = 1`, doc: `{"a":2,"b":1}`, want: true},
		{filter: `a = 1 OR b = 1`, doc: `{"a":2,"b":2}`, want: false},
		{filter: `a = 1 AND b = 1 AND c = 1`, doc: `{"a":1,"b":1,"c":1}`, want: true},
		{filter: `a = 1 AND b = 1 AND c = 1`, doc: `{"a":1,"b":1,"c":2}`, want: false},
		{filter: `a = 1 OR b = 1 OR c = 1`, doc: `{"c":1}`, want: true},
		{filter: `a = 1 OR b = 1 OR c = 1`, doc: `{}`, want: false},

		// AND binds tighter than OR
		{filter: `a = 1 OR b = 2 AND c = 3`, doc: `{"a":1}`, want: true},
		{filter: `a = 1 OR b = 2 AND c = 3`, doc: `{"b":2,"c":3}`, want: true},
		{filter: `a = 1 OR b = 2 AND c = 3`, doc: `{"b":2}`, want: false},

		// parentheses
		{filter: `(a = 1 OR b = 2) AND c = 3`, doc: `{"a":1,"c":3}`, want: true},
		{filter: `(a = 1 OR b = 2) AND c = 3`, doc: `{"a":1}`, want: false},
		{filter: `a = 1 AND (b = 2 OR c = 3)`, doc: `{"a":1,"c":3}`, want: true},
		{filter: `((a = 1))`, doc: `{"a":1}`, want: true},

		// NOT
		{filter: `NOT a = 1`, doc: `{"a":2}`, want: true},
		{filter: `NOT a = 1`, doc: `{"a":1}`, want: false},
		{filter: `NOT NOT a = 1`, doc: `{"a":1}`, want: true},
		{filter: `NOT a = 1 AND b = 2`, doc: `{"a":2,"b":2}`, want: true},
		{filter: `NOT (a = 1 OR b = 2)`, doc: `{"a":3,"b":3}`, want: true, knownIssue: "NOT followed by a parenthesized group is a syntax error"},
		{filter: `NOT (a = 1 OR b = 2)`, doc: `{"a":1}`, want: false, knownIssue: "NOT followed by a parenthesized group is a syntax error"},

		// NOT over a missing key: the missing test becomes false, then NOT makes it true
		{filter: `a != 1`, doc: `{}`, want: true},
		{filter: `NOT a = 1 AND b = 2`, doc: `{"b":2}`, want: true},

		// key order in the document does not change the result
		{filter: `a = 1 AND b = 2`, doc: `{"b":2,"a":1}`, want: true},
		{filter: `a = 1 AND b.c = 2`, doc: `{"b":{"c":2},"z":[1,2],"a":1}`, want: true},

		// the answer is decided early; the rest of a valid document is skipped
		{filter: `a = 1 OR b = 2`, doc: `{"a":1,"b":{"x":[1,{"y":[2,3]}],"z":"w"}}`, want: true},
		{filter: `a = 1 AND b = 2`, doc: `{"a":2,"b":{"x":[1,{"y":[2,3]}],"z":"w"}}`, want: false},

		// TRUE and FALSE
		{filter: `FALSE`, doc: `{}`, want: false},
		{filter: `FALSE OR a = 1`, doc: `{"a":1}`, want: true},
		{filter: `FALSE AND a = 1`, doc: `{"a":1}`, want: false},
		{filter: `TRUE OR a = 1`, doc: `{"a":2}`, want: true, knownIssue: "TRUE in an OR never becomes true"},
		{filter: `TRUE`, doc: `{}`, want: true, knownIssue: "a filter of only TRUE never matches"},
		{filter: `TRUE AND a = 1`, doc: `{"a":1}`, want: true, knownIssue: "TRUE in an AND never becomes true"},
		{filter: `a = 1 AND TRUE`, doc: `{"a":1}`, want: true, knownIssue: "TRUE in an AND never becomes true"},
		{filter: `NOT FALSE`, doc: `{}`, want: true},
	})
}

// P7: tests that read two values from the document (bookmarks).
func TestMatcherExprTwoValues(t *testing.T) {
	runMatchCases(t, []matchCase{
		{filter: `a > b`, doc: `{"a":3,"b":2}`, want: true},
		{filter: `a > b`, doc: `{"b":2,"a":3}`, want: true},
		{filter: `a > b`, doc: `{"a":2,"b":3}`, want: false},
		{filter: `a > b`, doc: `{"a":3}`, want: false},
		{filter: `a > b`, doc: `{"b":2}`, want: false},
		{filter: `a * 2 > b`, doc: `{"a":3,"b":5}`, want: true},
		{filter: `a * 2 > b`, doc: `{"b":5,"a":3}`, want: true},
		{filter: `a * 2 > b`, doc: `{"a":2,"b":5}`, want: false},

		// two values under the same parent object
		{filter: `x.lo < x.hi`, doc: `{"x":{"lo":1,"hi":2}}`, want: true},
		{filter: `x.lo < x.hi`, doc: `{"x":{"hi":2,"lo":1}}`, want: true},
		{filter: `x.lo < x.hi`, doc: `{"x":{"lo":3,"hi":2}}`, want: false},

		// values in different parts of the document
		{filter: `a.b = c.d`, doc: `{"a":{"b":"v"},"c":{"d":"v"}}`, want: true},
		{filter: `a.b = c.d`, doc: `{"c":{"d":"v"},"a":{"b":"w"}}`, want: false},
		{filter: `a[0] = a[1]`, doc: `{"a":[5,5]}`, want: true},
		{filter: `a[0] = a[1]`, doc: `{"a":[5,6]}`, want: false},

		// object and array values compared as a whole
		{filter: `a = b`, doc: `{"a":{"x":1},"b":{"x":1}}`, want: true},
		{filter: `a = b`, doc: `{"a":[1,2],"b":[1,2]}`, want: true},
		{filter: `a = b`, doc: `{"a":[1,2],"b":[2,1]}`, want: false},

		// a two-value test together with one-value tests
		{filter: `a > b AND c = 1`, doc: `{"c":1,"a":3,"b":2}`, want: true},
		{filter: `a > b OR c = 1`, doc: `{"a":1,"b":2,"c":1}`, want: true},
	})
}

// P8 and N5: math operators and functions.
func TestMatcherExprMathAndFunctions(t *testing.T) {
	runMatchCases(t, []matchCase{
		// operators
		{filter: `a + 1 = 3`, doc: `{"a":2}`, want: true},
		{filter: `a - 1 = 1`, doc: `{"a":2}`, want: true},
		{filter: `a * 3 = 6`, doc: `{"a":2}`, want: true},
		{filter: `a / 2 = 2`, doc: `{"a":4}`, want: true},
		{filter: `a % 2 = 1`, doc: `{"a":3}`, want: true},
		{filter: `a % 2 = 1`, doc: `{"a":4}`, want: false},
		{filter: `-a = -2`, doc: `{"a":2}`, want: true},
		{filter: `a + 1 > 5`, doc: `{"a":4}`, want: false},
		{filter: `a + b = 5`, doc: `{"a":2,"b":3}`, want: true},
		{filter: `a / 0 = 1`, doc: `{"a":3}`, want: false, knownIssue: "integer division by zero panics during Match"},
		{filter: `a % 0 = 1`, doc: `{"a":3}`, want: false, knownIssue: "integer modulo by zero panics during Match"},

		// rounding
		{filter: `ABS(a) = 5`, doc: `{"a":-5}`, want: true},
		{filter: `ABS(a) = 5`, doc: `{"a":5}`, want: true},
		{filter: `ABS(a) = 5`, doc: `{"a":4}`, want: false},
		{filter: `ROUND(a) = 2`, doc: `{"a":1.6}`, want: true},
		{filter: `ROUND(a) = 1`, doc: `{"a":1.4}`, want: true},
		{filter: `CEIL(a) = 2`, doc: `{"a":1.2}`, want: true},
		{filter: `FLOOR(a) = 1`, doc: `{"a":1.8}`, want: true},

		// powers and logarithms
		{filter: `POW(a, 2) = 9`, doc: `{"a":3}`, want: true},
		{filter: `SQRT(a) = 3`, doc: `{"a":9}`, want: true},
		{filter: `EXP(a) = 1`, doc: `{"a":0}`, want: true},
		{filter: `LN(a) = 0`, doc: `{"a":1}`, want: true},
		{filter: `LOG(a) = 2`, doc: `{"a":100}`, want: true},

		// trigonometry
		{filter: `SIN(a) = 0`, doc: `{"a":0}`, want: true},
		{filter: `COS(a) = 1`, doc: `{"a":0}`, want: true},
		{filter: `TAN(a) = 0`, doc: `{"a":0}`, want: true},
		{filter: `ASIN(a) = 0`, doc: `{"a":0}`, want: true},
		{filter: `ACOS(a) = 0`, doc: `{"a":1}`, want: true},
		{filter: `ATAN(a) = 0`, doc: `{"a":0}`, want: true},
		{filter: `ATAN2(a, 1) = 0`, doc: `{"a":0}`, want: true},
		{filter: `DEGREES(a) > 179.99`, doc: `{"a":3.14159}`, want: true},
		{filter: `RADIANS(a) > 3.14`, doc: `{"a":180}`, want: true},

		// constants
		{filter: `a > PI()`, doc: `{"a":4}`, want: true},
		{filter: `a > PI()`, doc: `{"a":3}`, want: false},
		{filter: `a > E()`, doc: `{"a":2.72}`, want: true},
		{filter: `a < E()`, doc: `{"a":2.71}`, want: true},

		// dates
		{filter: `DATE(d) > DATE("2020-01-01T00:00:00Z")`, doc: `{"d":"2021-01-01T00:00:00Z"}`, want: true},
		{filter: `DATE(d) > DATE("2020-01-01T00:00:00Z")`, doc: `{"d":"2019-01-01T00:00:00Z"}`, want: false},
		{filter: `DATE(d) = DATE("2020-01-01T00:00:00Z")`, doc: `{"d":"2020-01-01T00:00:00Z"}`, want: true},

		// regular expressions
		{filter: `REGEXP_CONTAINS(a, "^ab")`, doc: `{"a":"abc"}`, want: true},
		{filter: `REGEXP_CONTAINS(a, "^ab")`, doc: `{"a":"cab"}`, want: false},
		{filter: `REGEXP_CONTAINS(a, "b")`, doc: `{"a":"cab"}`, want: true},
		{filter: `REGEXP_CONTAINS(a, "[0-9]+$")`, doc: `{"a":"id-42"}`, want: true},
		{filter: `REGEXP_CONTAINS(a, "x")`, doc: `{}`, want: false},
		{filter: `NOT REGEXP_CONTAINS(a, "x")`, doc: `{"a":"abc"}`, want: true},
	})
}
