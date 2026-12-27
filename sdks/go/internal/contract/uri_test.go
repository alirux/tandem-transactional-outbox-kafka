package contract

import (
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
)

func TestADataSchemaIsAcceptedWhenTheRelayCanPublishIt(t *testing.T) {
	var file struct {
		Cases []struct{ Name, Value, Grammar string }
	}
	readVectors(t, "dataschema.json", &file)

	reading := grammarOfRFC3986()
	for _, c := range file.Cases {
		want := c.Grammar == "accept"
		if got := isURIReference(c.Value); got != want {
			t.Errorf("dataschema.json %s: accepted %t, want %t", c.Name, got, want)
		}
		if got := reading.accepts(c.Value); got != want {
			t.Errorf("dataschema.json %s: the second reading accepts %t, want %t", c.Name, got, want)
		}
	}
	logCount(t, "dataschema.json", len(file.Cases), nil)
}

// The cases a parser loses when it treats the parts of the value apart.
func TestADataSchemaRuleHoldsInEveryPartOfTheValue(t *testing.T) {
	values := map[string]bool{
		"http://?":       true, // the query is there, although empty
		"//?":            true,
		"x%41y:00":       false, // a scheme takes no escape
		"http://?#f":     true,
		"//h:0065535":    true,
		"//h:":           true,
		"//h:80:90":      false,
		"//[::1]":        true,
		"//[1.2.3.4]":    false, // an address, not of IPv6
		"//[fe80::1%25]": false,
	}
	for value, want := range values {
		if got := isURIReference(value); got != want {
			t.Errorf("%q: accepted %t, want %t", value, got, want)
		}
	}
}

func TestADataSchemaIsJudgedAsASecondReadingOfTheGrammarDoes(t *testing.T) {
	symbols := []string{
		"a", "F", "x", "7", "0", "80", "65535", "65536", "00000000000000000000443", "99999999999999999999",
		":", ":", "/", "/", "//", "://", "?", "#", "@", "[", "]", "[::1]", "[1::", "::", "1.2.3.4", "[v1.a]",
		"%", "%4", "%41", "%zz", "+", "-", ".", "_", "~", "!", "$", "&", "'", "(", ")", "*", ",", ";", "=",
		" ", "{", "\\", "|", "^", "`", "\"", "<", "é", "\x00", "\x7f", "http", "//h", "file:///",
	}
	random := rand.New(rand.NewPCG(3986, 6874))
	reading := grammarOfRFC3986()
	accepted := 0
	const values = 100_000
	for range values {
		var b strings.Builder
		for range 1 + random.IntN(9) {
			// Half the time among the symbols that make a value valid, or few would be accepted.
			from := symbols
			if random.IntN(2) == 0 {
				from = symbols[:25]
			}
			b.WriteString(from[random.IntN(len(from))])
		}
		value := b.String()
		want := reading.accepts(value)
		if got := isURIReference(value); got != want {
			t.Fatalf("%q: accepted %t, and by the second reading %t", value, got, want)
		}
		if want {
			accepted++
		}
	}
	if accepted < values/20 || accepted > values*19/20 {
		t.Errorf("%d of %d values accepted: the test hardly covers one of the verdicts", accepted, values)
	}
}

type grammar []*regexp.Regexp

func (g grammar) accepts(value string) bool {
	if emptyAuthorityAlone.MatchString(value) {
		return false
	}
	for _, production := range g {
		if production.MatchString(value) {
			return true
		}
	}
	return false
}

// grammarOfRFC3986 writes the productions of RFC 3986, appendix A, with the names they have there, and the
// four rules of the contract that narrow them.
func grammarOfRFC3986() grammar {
	const (
		pctEncoded = `%[0-9A-Fa-f]{2}`
		regChar    = `(?:[A-Za-z0-9\-._~!$&'()*+,;=]|` + pctEncoded + `)`
		pchar      = `(?:` + regChar + `|[:@])`
		segment    = pchar + `*`
		segmentNz  = pchar + `+`
		segmentNc  = `(?:` + regChar + `|@)+`

		scheme   = `[A-Za-z][A-Za-z0-9+\-.]*`
		query    = `(?:\?(?:` + pchar + `|[/?])*)`
		fragment = `(?:#(?:` + pchar + `|[/?])*)?`

		decOctet = `(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])`
		ipv4     = `(?:` + decOctet + `\.){3}` + decOctet
		h16      = `[0-9A-Fa-f]{1,4}`
		ls32     = `(?:` + h16 + `:` + h16 + `|` + ipv4 + `)`
		ipv6     = `(?:(?:` + h16 + `:){6}` + ls32 +
			`|::(?:` + h16 + `:){5}` + ls32 +
			`|(?:` + h16 + `)?::(?:` + h16 + `:){4}` + ls32 +
			`|(?:(?:` + h16 + `:){0,1}` + h16 + `)?::(?:` + h16 + `:){3}` + ls32 +
			`|(?:(?:` + h16 + `:){0,2}` + h16 + `)?::(?:` + h16 + `:){2}` + ls32 +
			`|(?:(?:` + h16 + `:){0,3}` + h16 + `)?::` + h16 + `:` + ls32 +
			`|(?:(?:` + h16 + `:){0,4}` + h16 + `)?::` + ls32 +
			`|(?:(?:` + h16 + `:){0,5}` + h16 + `)?::` + h16 +
			`|(?:(?:` + h16 + `:){0,6}` + h16 + `)?::)`

		userInfo = `(?:` + regChar + `|:)*@`
		host     = `(?:\[` + ipv6 + `\]|` + regChar + `*)`
		port     = `:0*(?:[0-9]{0,4}|[1-5][0-9]{4}|6[0-4][0-9]{3}|65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5])`

		authority    = `(?:` + userInfo + `)?` + host + `(?:` + port + `)?`
		pathAbempty  = `(?:/` + segment + `)*`
		pathAbsolute = `/(?:` + segmentNz + `(?:/` + segment + `)*)?`
		pathRootless = segmentNz + `(?:/` + segment + `)*`
		pathNoscheme = segmentNc + `(?:/` + segment + `)*`
	)
	alternatives := []string{
		`//` + authority + pathAbempty + query + `?`,
		pathAbsolute + query + `?`,
	}
	var g grammar
	for _, a := range append(alternatives, pathRootless+query+`?`, query) {
		g = append(g, regexp.MustCompile(`\A`+scheme+`:`+a+fragment+`\z`))
	}
	for _, a := range append(alternatives, pathNoscheme+query+`?`, query+`?`) {
		g = append(g, regexp.MustCompile(`\A`+a+fragment+`\z`))
	}
	return g
}

// An empty authority with nothing after it is the one rule the productions above do not state.
var emptyAuthorityAlone = regexp.MustCompile(`\A(?:[A-Za-z][A-Za-z0-9+\-.]*:)?//(?:#|\z)`)
