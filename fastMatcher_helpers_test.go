// Copyright 2026 Couchbase, Inc. All rights reserved.

package gojsonsm

// Shared helpers for the table-driven tests of the public matcher API:
// GetFilterExpressionMatcher, Transform / TransformWithError, NewFastMatcher,
// Match, MatchWithStatus, Reset and ExpressionMatched.
//
// A row with knownIssue set asserts the correct behaviour and is skipped,
// so that `go test -v` lists every known issue. Remove knownIssue when the
// issue is fixed. Set GOJSONSM_RUN_KNOWN_ISSUES=1 to run these rows too.

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// collateCheck says what to assert about the MatcherCollateUsed status flag.
type collateCheck int

const (
	collateAny   collateCheck = iota // do not check the flag
	collateClear                     // the flag must not be set
	collateSet                       // the flag must be set
)

type matchCase struct {
	name       string
	filter     string
	doc        string
	want       bool
	wantErr    bool // Match must return an error
	collate    collateCheck
	knownIssue string
}

// runMatchCases compiles each filter with GetFilterExpressionMatcher and runs
// MatchWithStatus on its document with a new matcher.
func runMatchCases(t *testing.T, cases []matchCase) {
	t.Helper()
	for _, tc := range cases {
		tc := tc
		name := tc.name
		if name == "" {
			name = tc.filter + " | " + tc.doc
		}
		t.Run(name, func(t *testing.T) {
			skipKnownIssue(t, tc.knownIssue)
			matcher, err := GetFilterExpressionMatcher(tc.filter)
			require.NoError(t, err, "filter: %s", tc.filter)

			var got bool
			var status int
			require.NotPanics(t, func() {
				got, status, err = matcher.MatchWithStatus([]byte(tc.doc))
			}, "filter: %s, doc: %s", tc.filter, tc.doc)

			if tc.wantErr {
				assert.Error(t, err, "filter: %s, doc: %s", tc.filter, tc.doc)
				return
			}
			require.NoError(t, err, "filter: %s, doc: %s", tc.filter, tc.doc)
			assert.Equal(t, tc.want, got, "filter: %s, doc: %s", tc.filter, tc.doc)

			switch tc.collate {
			case collateClear:
				assert.Zero(t, status&MatcherCollateUsed, "collate flag set, filter: %s, doc: %s", tc.filter, tc.doc)
			case collateSet:
				assert.NotZero(t, status&MatcherCollateUsed, "collate flag not set, filter: %s, doc: %s", tc.filter, tc.doc)
			}
		})
	}
}

// skipKnownIssue skips a test that asserts the correct behaviour for a known
// issue, unless GOJSONSM_RUN_KNOWN_ISSUES is set.
func skipKnownIssue(t *testing.T, issue string) {
	t.Helper()
	if issue != "" && os.Getenv("GOJSONSM_RUN_KNOWN_ISSUES") == "" {
		t.Skip("known issue: " + issue)
	}
}

// parseExpr returns the Expression for a filter string, through the public parser.
func parseExpr(t *testing.T, filter string) Expression {
	t.Helper()
	_, fe, err := NewFilterExpressionParser(filter)
	require.NoError(t, err, filter)
	expr, err := fe.OutputExpression()
	require.NoError(t, err, filter)
	return expr
}

// Collection tests: one row is a SATISFIES body, run with ANY, EVERY and
// ANY AND EVERY against a list of arrays.

const missingArray = "<missing>"

type loopDoc struct {
	label string
	xs    string // value of the "xs" field, or missingArray
	// want holds the results for ANY, EVERY and ANY AND EVERY, as 'T' or 'F'
	want       string
	collate    collateCheck
	knownIssue string
	// issueFor limits knownIssue to one quantifier; empty means all of them
	issueFor string
}

type loopRow struct {
	id   string
	body string // the SATISFIES expression; the loop variable is x, the array is xs
	docs []loopDoc
}

var loopQuantifiers = []string{"ANY", "EVERY", "ANY AND EVERY"}

// allSomeNone returns the three standard arrays for a body: every element
// satisfies it, some elements do, and no element does.
func allSomeNone(all, some, none string) []loopDoc {
	return []loopDoc{
		{label: "all", xs: all, want: "TTT"},
		{label: "some", xs: some, want: "TFF"},
		{label: "none", xs: none, want: "FFF"},
	}
}

// loopDocument puts xs into a document that also has top-level fields
// name and lim, which some bodies compare against.
func loopDocument(xs string) string {
	if xs == missingArray {
		return `{"name":"n1","lim":10}`
	}
	return `{"name":"n1","lim":10,"xs":` + xs + `}`
}

func runLoopRows(t *testing.T, rows []loopRow) {
	t.Helper()
	var cases []matchCase
	for _, row := range rows {
		for _, d := range row.docs {
			if len(d.want) != len(loopQuantifiers) {
				t.Fatalf("%s/%s: want must have %d results", row.id, d.label, len(loopQuantifiers))
			}
			for i, q := range loopQuantifiers {
				issue := d.knownIssue
				if d.issueFor != "" && d.issueFor != q {
					issue = ""
				}
				cases = append(cases, matchCase{
					name:       fmt.Sprintf("%s/%s/%s", row.id, q, d.label),
					filter:     fmt.Sprintf("%s x IN xs SATISFIES %s END", q, row.body),
					doc:        loopDocument(d.xs),
					want:       d.want[i] == 'T',
					collate:    d.collate,
					knownIssue: issue,
				})
			}
		}
	}
	runMatchCases(t, cases)
}
