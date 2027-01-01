package contract

import (
	"net/netip"
	"strings"
)

const (
	digits     = "0123456789"
	letters    = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	unreserved = letters + digits + "-._~"
	subDelims  = "!$&'()*+,;="

	regNameChars  = unreserved + subDelims
	userInfoChars = regNameChars + ":"
	pathChars     = regNameChars + ":@/" // pchar and the slash between segments
	queryChars    = pathChars + "?"      // of a fragment too

	maxPort = 65535
)

// isURIReference tells whether the relay can build a CloudEvent with this dataschema: the URI-reference of
// RFC 3986, narrowed where the relay's own parser accepts less. net/url accepts values that parser refuses,
// and a row holding one could never be published.
func isURIReference(s string) bool {
	rest, fragment, _ := strings.Cut(s, "#")
	if !consistsOf(fragment, queryChars) {
		return false
	}

	// A relative reference has no colon in its first segment, so one found there ends a scheme.
	if i := strings.IndexAny(rest, ":/?"); i >= 0 && rest[i] == ':' {
		scheme := rest[:i]
		rest = rest[i+1:]
		if !isScheme(scheme) || rest == "" {
			return false
		}
	}

	hierarchy, query, hasQuery := strings.Cut(rest, "?")
	if !consistsOf(query, queryChars) {
		return false
	}

	path := hierarchy
	if afterSlashes, ok := strings.CutPrefix(hierarchy, "//"); ok {
		end := strings.IndexByte(afterSlashes, '/')
		if end < 0 {
			end = len(afterSlashes)
		}
		authority := afterSlashes[:end]
		path = afterSlashes[end:]
		if authority == "" && path == "" && !hasQuery {
			return false
		}
		if !isAuthority(authority) {
			return false
		}
	}
	return consistsOf(path, pathChars)
}

// isScheme has a check of its own because a scheme, unlike every other part, takes no %XX escape.
func isScheme(s string) bool {
	return s != "" && strings.IndexByte(letters, s[0]) >= 0 && strings.Trim(s, letters+digits+"+-.") == ""
}

func isAuthority(s string) bool {
	if userInfo, hostAndPort, ok := strings.Cut(s, "@"); ok {
		if !consistsOf(userInfo, userInfoChars) {
			return false
		}
		s = hostAndPort
	}

	if inBrackets, ok := strings.CutPrefix(s, "["); ok {
		address, port, closed := strings.Cut(inBrackets, "]")
		if !closed || !isIPv6(address) {
			return false
		}
		if port == "" {
			return true
		}
		port, ok = strings.CutPrefix(port, ":")
		return ok && isPort(port)
	}

	host, port, _ := strings.Cut(s, ":")
	return consistsOf(host, regNameChars) && isPort(port)
}

func isIPv6(s string) bool {
	address, err := netip.ParseAddr(s)
	return err == nil && address.Is6() && address.Zone() == ""
}

// isPort bounds the value and not the number of digits, so leading zeros are free. No port at all, after a
// colon or without one, is a port too.
func isPort(s string) bool {
	value := 0
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
		value = value*10 + int(s[i]-'0')
		if value > maxPort {
			return false
		}
	}
	return true
}

// consistsOf tells whether every byte of s is one of the allowed ones or part of a %XX escape.
func consistsOf(s, allowed string) bool {
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '%':
			if i+2 >= len(s) || !isHexDigit(s[i+1]) || !isHexDigit(s[i+2]) {
				return false
			}
			i += 2
		case strings.IndexByte(allowed, s[i]) < 0:
			return false
		}
	}
	return true
}

func isHexDigit(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}
