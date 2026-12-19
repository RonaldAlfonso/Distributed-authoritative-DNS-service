package zone

// The master file: the text form of a zone (RFC 1035 section 5). Port of src/p18/core/masterfile.py.
//
// Load reads the text and builds a validated zone; Format writes a zone as text that Load reads back. The core does no input or output:
// the caller reads the file and passes its text.
//
// Supported: $ORIGIN and $TTL, @, relative names, a blank owner that repeats the previous one, parentheses that continue a record over
// lines, comments, quoted strings with \" and \DDD escapes, the class and the TTL in either order, and TTLs with units (1h30m). Only
// class IN and the types of SupportedTypes are accepted. $INCLUDE and $GENERATE are refused. The apex is the owner of the SOA record.
//
// A record that omits its TTL takes $TTL, or else the last TTL written. The detail of an error starts with the line number when the
// problem is in one record. Codes and details are those of the Python module, word for word, and tests/golden/masterfile-cases.jsonl.gz
// holds what Python does with several thousand inputs. Two deliberate differences, both on input Python reads by accident:
//
//   - a time with units takes ASCII digits only. Python's \d also matches other decimal digits, so it reads "\u0663h" (an Arabic-Indic
//     three) as three hours.
//   - the text must be UTF-8. Python receives text already decoded and never sees bytes that are not.

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"p18/internal/canonical"
	"p18/internal/dns"
)

var typeNumbers = map[string]uint16{
	"A":     dns.TypeA,
	"AAAA":  dns.TypeAAAA,
	"NS":    dns.TypeNS,
	"CNAME": dns.TypeCNAME,
	"SOA":   dns.TypeSOA,
	"MX":    dns.TypeMX,
	"TXT":   dns.TypeTXT,
}

var typeNames = map[uint16]string{}

func init() {
	for name, number := range typeNumbers {
		typeNames[number] = name
	}
}

var otherClasses = map[string]bool{"CH": true, "HS": true, "CS": true, "NONE": true, "ANY": true}

// MaxNumberDigits bounds every number of the format. Python needs it to keep int() away from strings of thousands of digits; here it keeps
// the same inputs refused.
const MaxNumberDigits = 20

// saturated stands for any number above what fits in 64 bits. Only comparisons with limits far below it follow, so the exact value is not
// needed: Python, with integers of any size, refuses the same inputs.
const saturated = ^uint64(0)

// token is one word of an entry. A quoted token came from "..." and is never a TTL.
type token struct {
	text   string
	quoted bool
}

// entry is one logical line: parentheses join physical lines into one.
type entry struct {
	line        int // where the entry starts
	startsBlank bool
	tokens      []token
}

func lineError(code string, line int, format string, args ...any) *Error {
	return &Error{code, fmt.Sprintf("line %d: ", line) + fmt.Sprintf(format, args...)}
}

func syntax(line int, format string, args ...any) *Error {
	return lineError("parse_error", line, format, args...)
}

// repr quotes a token as Python's %r does, so that the details read the same in both languages.
func repr(text string) string { return canonical.Repr(text) }

// checkUTF8 refuses text that is not UTF-8, at the line of the first bad byte.
func checkUTF8(text string) *Error {
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if r == utf8.RuneError && size == 1 {
			return syntax(1+strings.Count(text[:i], "\n"), "a character that cannot be encoded as UTF-8")
		}
		i += size
	}
	return nil
}

// tokenize splits the text into entries. It walks bytes, not characters: every byte it gives a meaning to is ASCII, and the bytes of a
// longer UTF-8 character are all above 0x7F, so the tokens hold the same characters as Python's.
func tokenize(text string) ([]entry, *Error) {
	if err := checkUTF8(text); err != nil {
		return nil, err
	}
	var entries []entry
	var tokens []token
	var buf []byte
	inToken, quoted := false, false
	depth, openedAt := 0, 1
	line, entryLine := 1, 1
	startsBlank, atLineStart := false, true

	endToken := func() {
		if inToken {
			tokens = append(tokens, token{string(buf), quoted})
			buf = buf[:0]
			inToken, quoted = false, false
		}
	}

	n := len(text)
	for i := 0; i < n; {
		ch := text[i]
		if atLineStart && depth == 0 && len(tokens) == 0 {
			startsBlank = ch == ' ' || ch == '\t'
			entryLine = line
		}
		atLineStart = false
		switch {
		case ch == '\\':
			if i+1 >= n {
				return nil, syntax(line, "backslash at the end of the text")
			}
			if text[i+1] == '\n' {
				return nil, syntax(line, "backslash before a line break")
			}
			buf = append(buf, ch, text[i+1])
			inToken = true
			i += 2
		case ch == '"':
			if inToken && !quoted {
				return nil, syntax(line, "quote inside a word")
			}
			i++
			quoted, inToken = true, true
			for {
				if i >= n || text[i] == '\n' {
					return nil, syntax(line, "unterminated quoted string")
				}
				if text[i] == '\\' {
					if i+1 >= n || text[i+1] == '\n' {
						return nil, syntax(line, "unterminated quoted string")
					}
					buf = append(buf, text[i], text[i+1])
					i += 2
				} else if text[i] == '"' {
					i++
					break
				} else {
					buf = append(buf, text[i])
					i++
				}
			}
			endToken()
		case ch == ';':
			endToken()
			for i < n && text[i] != '\n' {
				i++
			}
		case ch == '(':
			endToken()
			if depth == 0 {
				openedAt = line
			}
			depth++
			i++
		case ch == ')':
			endToken()
			if depth == 0 {
				return nil, syntax(line, "unmatched )")
			}
			depth--
			i++
		case ch == ' ' || ch == '\t' || ch == '\r':
			endToken()
			i++
		case ch == '\n':
			endToken()
			i++
			line++
			atLineStart = true
			if depth == 0 && len(tokens) > 0 {
				entries = append(entries, entry{entryLine, startsBlank, tokens})
				tokens = nil
			}
		default:
			buf = append(buf, ch)
			inToken = true
			i++
		}
	}
	endToken()
	if depth != 0 {
		return nil, syntax(openedAt, "unclosed (")
	}
	if len(tokens) > 0 {
		entries = append(entries, entry{entryLine, startsBlank, tokens})
	}
	return entries, nil
}

// resolveName reads a name of the file: @ is the origin, a name with a final dot is absolute, any other is relative to the origin.
// origin is nil while no origin is known.
func resolveName(text string, origin *dns.Name, line int) (dns.Name, *Error) {
	if text == "@" {
		if origin == nil {
			return dns.Name{}, lineError("no_origin", line, "'@' used before an origin is known")
		}
		return *origin, nil
	}
	// A final dot makes the name absolute unless a backslash escapes it, which an odd number of backslashes before it does.
	absolute := false
	if body, found := strings.CutSuffix(text, "."); found {
		absolute = (len(body)-len(strings.TrimRight(body, `\`)))%2 == 0
	}
	name, err := dns.ParseName(text)
	if err != nil {
		return dns.Name{}, syntax(line, "bad name %s: %s", repr(text), err)
	}
	if absolute {
		return name, nil
	}
	if origin == nil {
		return dns.Name{}, lineError("no_origin", line, "relative name %s before an origin is known", repr(text))
	}
	labels := append(append([][]byte{}, name.Labels()...), origin.Labels()...)
	joined, err := dns.MakeName(labels)
	if err != nil {
		return dns.Name{}, syntax(line, "bad name %s: %s", repr(text), err)
	}
	return joined, nil
}

func isDigit(b byte) bool { return '0' <= b && b <= '9' }

// isDecimal is a plain number: ASCII digits only, at most MaxNumberDigits of them.
func isDecimal(text string) bool {
	if text == "" || len(text) > MaxNumberDigits {
		return false
	}
	for i := 0; i < len(text); i++ {
		if !isDigit(text[i]) {
			return false
		}
	}
	return true
}

// decimal is the value of ASCII digits, or saturated when it does not fit in 64 bits.
func decimal(digits string) uint64 {
	var v uint64
	for i := 0; i < len(digits); i++ {
		d := uint64(digits[i] - '0')
		if v > (saturated-d)/10 {
			return saturated
		}
		v = v*10 + d
	}
	return v
}

func unitSeconds(b byte) uint64 {
	switch b {
	case 's', 'S':
		return 1
	case 'm', 'M':
		return 60
	case 'h', 'H':
		return 3600
	case 'd', 'D':
		return 86400
	case 'w', 'W':
		return 604800
	}
	return 0
}

// parseTTL reads seconds, or the units form of BIND (1h30m: groups of digits and a unit). ok is false if the text is not a time.
func parseTTL(text string) (seconds uint64, ok bool) {
	if isDecimal(text) {
		return decimal(text), true
	}
	if text == "" || len(text) > 4*MaxNumberDigits {
		return 0, false
	}
	var total uint64
	for i := 0; i < len(text); {
		start := i
		for i < len(text) && isDigit(text[i]) {
			i++
		}
		if i == start || i-start > MaxNumberDigits || i == len(text) {
			return 0, false
		}
		unit := unitSeconds(text[i])
		if unit == 0 {
			return 0, false
		}
		count := decimal(text[start:i])
		if count > (saturated-total)/unit {
			total = saturated
		} else {
			total += count * unit
		}
		i++
	}
	return total, true
}

// number reads one numeric field of an rdata value and checks it against its upper limit.
func number(text string, upper uint64, what string, line int, units bool) (uint64, *Error) {
	var value uint64
	ok := false
	if units {
		value, ok = parseTTL(text)
	} else if isDecimal(text) {
		value, ok = decimal(text), true
	}
	if !ok || value > upper {
		return 0, syntax(line, "bad %s %s", what, repr(text))
	}
	return value, nil
}

// unescape turns the text of a character string into its octets: \DDD is one octet, a backslash before any other character is that
// character.
func unescape(raw string, line int) ([]byte, *Error) {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		switch {
		case raw[i] != '\\':
			out = append(out, raw[i])
			i++
		case i+1 < len(raw) && isDigit(raw[i+1]):
			digits := raw[i+1 : min(i+4, len(raw))]
			if len(digits) < 3 || !isDecimal(digits) || decimal(digits) > 255 {
				return nil, syntax(line, `bad \DDD escape in a string`)
			}
			out = append(out, byte(decimal(digits)))
			i += 4
		case i+1 < len(raw):
			out = append(out, raw[i+1])
			i += 2
		default:
			return nil, syntax(line, "dangling backslash in a string")
		}
	}
	return out, nil
}

// ipv4 reads the address of an A record: four decimal parts of at most three digits. A leading zero is allowed, as in Python.
func ipv4(text string, line int) ([]byte, *Error) {
	parts := strings.Split(text, ".")
	if len(parts) != 4 {
		return nil, syntax(line, "bad IPv4 address %s", repr(text))
	}
	out := make([]byte, 4)
	for i, p := range parts {
		if len(p) > 3 || !isDecimal(p) || decimal(p) > 255 {
			return nil, syntax(line, "bad IPv4 address %s", repr(text))
		}
		out[i] = byte(decimal(p))
	}
	return out, nil
}

// ipv6 reads the address of an AAAA record. The core may not use net/netip, so this is the parser of Python's ipaddress.IPv6Address
// written again, rule for rule; a zone (%) and a prefix (/) are refused.
func ipv6(text string, line int) ([]byte, *Error) {
	address, ok := parseIPv6(text)
	if !ok {
		return nil, syntax(line, "bad IPv6 address %s", repr(text))
	}
	return address, nil
}

func parseIPv6(text string) ([]byte, bool) {
	const hextets = 8
	if text == "" || strings.ContainsAny(text, "%/") {
		return nil, false
	}
	parts := strings.Split(text, ":")
	if len(parts) < 3 {
		return nil, false
	}
	if last := parts[len(parts)-1]; strings.Contains(last, ".") { // an IPv4 suffix, read as two hextets
		v4, ok := parseIPv4Strict(last)
		if !ok {
			return nil, false
		}
		parts = append(parts[:len(parts)-1], strconv.FormatUint(uint64(v4>>16), 16), strconv.FormatUint(uint64(v4&0xFFFF), 16))
	}
	if len(parts) > hextets+1 {
		return nil, false
	}
	skip := -1 // the empty part of "::", ignoring the ends
	for i := 1; i < len(parts)-1; i++ {
		if parts[i] == "" {
			if skip >= 0 {
				return nil, false
			}
			skip = i
		}
	}
	var hi, lo, skipped int
	if skip >= 0 {
		hi, lo = skip, len(parts)-skip-1
		if parts[0] == "" {
			if hi--; hi != 0 {
				return nil, false
			}
		}
		if parts[len(parts)-1] == "" {
			if lo--; lo != 0 {
				return nil, false
			}
		}
		if skipped = hextets - (hi + lo); skipped < 1 {
			return nil, false
		}
	} else {
		if len(parts) != hextets || parts[0] == "" || parts[len(parts)-1] == "" {
			return nil, false
		}
		hi = len(parts)
	}
	out := make([]byte, 0, 16)
	put := func(part string) bool {
		v, ok := parseHextet(part)
		out = append(out, byte(v>>8), byte(v))
		return ok
	}
	for i := 0; i < hi; i++ {
		if !put(parts[i]) {
			return nil, false
		}
	}
	out = append(out, make([]byte, 2*skipped)...)
	for i := len(parts) - lo; i < len(parts); i++ {
		if !put(parts[i]) {
			return nil, false
		}
	}
	return out, true
}

// parseHextet reads one to four hex digits. With an explicit base, ParseUint takes digits only: no sign, prefix or underscore.
func parseHextet(text string) (uint16, bool) {
	if text == "" || len(text) > 4 {
		return 0, false
	}
	v, err := strconv.ParseUint(text, 16, 16)
	return uint16(v), err == nil
}

// parseIPv4Strict is Python's IPv4Address, used for the suffix of an IPv6 address: unlike an A record, no leading zeros.
func parseIPv4Strict(text string) (uint32, bool) {
	parts := strings.Split(text, ".")
	if len(parts) != 4 {
		return 0, false
	}
	var v uint32
	for _, p := range parts {
		if !isDecimal(p) || len(p) > 3 || (p != "0" && p[0] == '0') || decimal(p) > 255 {
			return 0, false
		}
		v = v<<8 | uint32(decimal(p))
	}
	return v, true
}

// formatIPv6 is str(ipaddress.IPv6Address): lower-case hextets, the longest run of two or more zero hextets (the first one on a tie)
// written as "::". An IPv4-mapped address is ::ffff: and the IPv4 address in dotted form (RFC 5952 section 5), as Python writes it since
// its patch releases of 2025; masterfile.py writes that form on every release.
func formatIPv6(address []byte) string {
	if isIPv4Mapped(address) {
		return fmt.Sprintf("::ffff:%d.%d.%d.%d", address[12], address[13], address[14], address[15])
	}
	parts := make([]string, 8)
	for i := range parts {
		parts[i] = strconv.FormatUint(uint64(address[2*i])<<8|uint64(address[2*i+1]), 16)
	}
	bestStart, bestLen, start, length := -1, 0, -1, 0
	for i, p := range parts {
		if p != "0" {
			start, length = -1, 0
			continue
		}
		length++
		if start == -1 {
			start = i
		}
		if length > bestLen {
			bestStart, bestLen = start, length
		}
	}
	if bestLen > 1 {
		end := bestStart + bestLen
		joined := append(append(append([]string{}, parts[:bestStart]...), ""), parts[end:]...)
		if end == len(parts) {
			joined = append(joined, "")
		}
		if bestStart == 0 {
			joined = append([]string{""}, joined...)
		}
		parts = joined
	}
	return strings.Join(parts, ":")
}

// isIPv4Mapped is true for ::ffff:0:0/96: ten zero octets, then two of 0xFF.
func isIPv4Mapped(address []byte) bool {
	for _, b := range address[:10] {
		if b != 0 {
			return false
		}
	}
	return address[10] == 0xFF && address[11] == 0xFF
}

// parseRdata reads the fields of one value. A type that is not one of the others is read as TXT, as Python does: callers pass a
// supported type.
func parseRdata(rtype uint16, tokens []token, origin *dns.Name, line int) (dns.Rdata, *Error) {
	texts := make([]string, len(tokens))
	for i, t := range tokens {
		texts[i] = t.text
	}
	expect := func(count int) *Error {
		if len(texts) != count {
			return syntax(line, "%s needs %d fields, found %d", typeNames[rtype], count, len(texts))
		}
		return nil
	}
	switch rtype {
	case dns.TypeA:
		if err := expect(1); err != nil {
			return nil, err
		}
		address, err := ipv4(texts[0], line)
		if err != nil {
			return nil, err
		}
		return dns.A{Address: address}, nil
	case dns.TypeAAAA:
		if err := expect(1); err != nil {
			return nil, err
		}
		address, err := ipv6(texts[0], line)
		if err != nil {
			return nil, err
		}
		return dns.AAAA{Address: address}, nil
	case dns.TypeNS, dns.TypeCNAME:
		if err := expect(1); err != nil {
			return nil, err
		}
		name, err := resolveName(texts[0], origin, line)
		if err != nil {
			return nil, err
		}
		return dns.NameData{Name: name}, nil
	case dns.TypeMX:
		if err := expect(2); err != nil {
			return nil, err
		}
		preference, err := number(texts[0], 0xFFFF, "MX preference", line, false)
		if err != nil {
			return nil, err
		}
		exchange, err := resolveName(texts[1], origin, line)
		if err != nil {
			return nil, err
		}
		return dns.MX{Preference: uint16(preference), Exchange: exchange}, nil
	case dns.TypeSOA:
		if err := expect(7); err != nil {
			return nil, err
		}
		mname, err := resolveName(texts[0], origin, line)
		if err != nil {
			return nil, err
		}
		rname, err := resolveName(texts[1], origin, line)
		if err != nil {
			return nil, err
		}
		var fields [5]uint32
		for i, what := range []string{"SOA serial", "SOA refresh", "SOA retry", "SOA expire", "SOA minimum"} {
			v, err := number(texts[2+i], 0xFFFFFFFF, what, line, i > 0) // the four times take units, the serial does not
			if err != nil {
				return nil, err
			}
			fields[i] = uint32(v)
		}
		return dns.SOA{Mname: mname, Rname: rname, Serial: fields[0], Refresh: fields[1], Retry: fields[2], Expire: fields[3],
			Minimum: fields[4]}, nil
	}
	if len(texts) == 0 {
		return nil, syntax(line, "TXT needs at least one string")
	}
	strs := make([][]byte, len(texts))
	for i, t := range texts {
		s, err := unescape(t, line)
		if err != nil {
			return nil, err
		}
		strs[i] = s
	}
	return dns.TXT{Strings: strs}, nil
}

// group is the values written for one owner and type, with the TTL and the line of the first of them.
type group struct {
	owner  dns.Name
	rtype  uint16
	ttl    uint64
	line   int
	values []dns.Rdata
}

func load(text string, origin *dns.Name, version uint64) (*Zone, *Error) {
	entries, err := tokenize(text)
	if err != nil {
		return nil, err
	}
	var defaultTTL, lastTTL uint64
	hasDefault, hasLast := false, false
	var lastOwner dns.Name
	hasOwner := false
	type key struct {
		owner string
		rtype uint16
	}
	groups := map[key]*group{}
	var order []*group
	for _, e := range entries {
		line := e.line
		first := e.tokens[0].text
		if !e.startsBlank && strings.HasPrefix(first, "$") {
			args := e.tokens[1:]
			switch strings.ToUpper(first) {
			case "$ORIGIN":
				if len(args) != 1 {
					return nil, syntax(line, "$ORIGIN needs one name")
				}
				name, err := resolveName(args[0].text, origin, line)
				if err != nil {
					return nil, err
				}
				origin = &name
			case "$TTL":
				ok := false
				if len(args) == 1 {
					defaultTTL, ok = parseTTL(args[0].text)
				}
				if !ok {
					return nil, syntax(line, "$TTL needs one time value")
				}
				if defaultTTL > MaxTTL {
					return nil, lineError("invalid_ttl", line, "TTL above %d", MaxTTL)
				}
				hasDefault = true
			default:
				return nil, syntax(line, "%s is not supported", first)
			}
			continue
		}

		tokens := e.tokens
		var owner dns.Name
		pos := 0
		if e.startsBlank {
			if !hasOwner {
				return nil, syntax(line, "record without an owner name")
			}
			owner = lastOwner
		} else {
			if owner, err = resolveName(first, origin, line); err != nil {
				return nil, err
			}
			pos = 1
		}

		// The TTL and the class come in either order, each at most once, before the type.
		var ttl uint64
		hasTTL, seenClass := false, false
		for ; pos < len(tokens); pos++ {
			word := tokens[pos].text
			upper := strings.ToUpper(word)
			if seconds, isTime := parseTTL(word); !hasTTL && isTime && !tokens[pos].quoted {
				ttl, hasTTL = seconds, true
			} else if !seenClass && upper == "IN" {
				seenClass = true
			} else if otherClasses[upper] {
				return nil, lineError("invalid_rdata", line, "class %s is not supported, only IN", upper)
			} else {
				break
			}
		}
		if pos >= len(tokens) {
			return nil, syntax(line, "record without a type")
		}
		typeWord := strings.ToUpper(tokens[pos].text)
		rtype, known := typeNumbers[typeWord]
		if !known {
			return nil, lineError("invalid_rdata", line, "type %s is not supported", tokens[pos].text)
		}
		switch {
		case hasTTL:
			lastTTL, hasLast = ttl, true
		case hasDefault:
			ttl = defaultTTL
		case hasLast:
			ttl = lastTTL
		default:
			return nil, lineError("missing_ttl", line, "no TTL and no $TTL before it")
		}
		if ttl > MaxTTL {
			return nil, lineError("invalid_ttl", line, "TTL above %d", MaxTTL)
		}
		rdata, err := parseRdata(rtype, tokens[pos+1:], origin, line)
		if err != nil {
			return nil, err
		}
		lastOwner, hasOwner = owner, true
		k := key{owner.Key(), rtype}
		g := groups[k]
		if g == nil {
			g = &group{owner: owner, rtype: rtype, ttl: ttl, line: line}
			groups[k] = g
			order = append(order, g)
		}
		if g.ttl != ttl {
			return nil, lineError("ttl_mismatch", line, "%s type %s has TTL %d, but line %d gave %d", owner, typeWord, ttl, g.line, g.ttl)
		}
		g.values = append(g.values, rdata)
	}

	rrsets := make([]*RRset, 0, len(order))
	var soaOwners []dns.Name
	for _, g := range order {
		rs, err := MakeRRset(g.owner, int64(g.rtype), int64(g.ttl), g.values)
		if err != nil {
			return nil, lineError(err.Code, g.line, "%s", err.Detail)
		}
		rrsets = append(rrsets, rs)
		if rs.Type == dns.TypeSOA {
			soaOwners = append(soaOwners, rs.Name)
		}
	}
	if len(soaOwners) != 1 {
		return nil, zerr("soa_invalid", "a zone file needs exactly one SOA record, found %d owners", len(soaOwners))
	}
	return Make(soaOwners[0], rrsets, version)
}

// Load builds a zone from master-file text. origin is the starting $ORIGIN, or "" for none: then the text must set one before its first
// relative name. The zone gets the given version.
func Load(text, origin string, version uint64) (*Zone, *Error) {
	var start *dns.Name
	if origin != "" {
		name, err := dns.ParseName(origin)
		if err != nil {
			return nil, &Error{"parse_error", "bad origin: " + err.Error()}
		}
		start = &name
	}
	return load(text, start, version)
}

// quote writes a character string between double quotes: " and \ escaped, printable ASCII as it is, any other octet as \DDD.
func quote(data []byte) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, b := range data {
		switch {
		case b == '"' || b == '\\':
			out.WriteByte('\\')
			out.WriteByte(b)
		case 0x20 <= b && b <= 0x7E:
			out.WriteByte(b)
		default:
			fmt.Fprintf(&out, "\\%03d", b)
		}
	}
	out.WriteByte('"')
	return out.String()
}

// FormatRdata is the text form of one value, as ParseRdataText reads it. The value must be of the class its type calls for.
func FormatRdata(rtype uint16, rd dns.Rdata) string {
	switch rtype {
	case dns.TypeA:
		address := rd.(dns.A).Address
		parts := make([]string, len(address))
		for i, b := range address {
			parts[i] = strconv.Itoa(int(b))
		}
		return strings.Join(parts, ".")
	case dns.TypeAAAA:
		return formatIPv6(rd.(dns.AAAA).Address)
	case dns.TypeNS, dns.TypeCNAME:
		return rd.(dns.NameData).Name.String()
	case dns.TypeMX:
		v := rd.(dns.MX)
		return fmt.Sprintf("%d %s", v.Preference, v.Exchange)
	case dns.TypeSOA:
		v := rd.(dns.SOA)
		return fmt.Sprintf("%s %s %d %d %d %d %d", v.Mname, v.Rname, v.Serial, v.Refresh, v.Retry, v.Expire, v.Minimum)
	}
	strs := rd.(dns.TXT).Strings
	parts := make([]string, len(strs))
	for i, s := range strs {
		parts[i] = quote(s)
	}
	return strings.Join(parts, " ")
}

// Format is the master-file text of the zone: the SOA first, then the other record sets in canonical order (names as in RFC 4034
// section 6.1, then type). The order does not depend on how the node came to hold the zone, so the text is the same on every replica that
// holds the same version. Load reads it back.
func Format(z *Zone) string {
	apexSOA := func(rs *RRset) bool { return rs.Type == dns.TypeSOA && rs.Name.Equal(z.Apex) }
	rrsets := z.RRsets()
	slices.SortStableFunc(rrsets, func(a, b *RRset) int {
		if x, y := apexSOA(a), apexSOA(b); x != y {
			if x {
				return -1
			}
			return 1
		}
		if c := dns.CompareNames(a.Name, b.Name); c != 0 {
			return c
		}
		return cmp.Compare(a.Type, b.Type)
	})
	var out strings.Builder
	out.WriteString("$ORIGIN " + z.Apex.String() + "\n")
	for _, rs := range rrsets {
		for _, rd := range rs.Rdata {
			fmt.Fprintf(&out, "%s %d IN %s %s\n", rs.Name, rs.TTL, typeNames[rs.Type], FormatRdata(rs.Type, rd))
		}
	}
	return out.String()
}

// --- the pieces other packages need to read and write the text form of single values ------------------------------------------------
// The administrative interface takes a name or an rdata value as text, in the same form as a master file. It checks the JSON types of
// its fields itself, so these take Go strings.

// TypeNumber is the number of a supported record type from its mnemonic ("A", "mx"), in any case. ok is false for any other text.
func TypeNumber(mnemonic string) (rtype uint16, ok bool) {
	rtype, ok = typeNumbers[strings.ToUpper(mnemonic)]
	return rtype, ok
}

// TypeName is the mnemonic of a supported record type.
func TypeName(rtype uint16) (name string, ok bool) {
	name, ok = typeNames[rtype]
	return name, ok
}

// ParseTime reads seconds from a JSON value: a non-negative integer, or a string in the master-file form ("300", "1h30m"). ok is false
// for anything else. A value past 64 bits comes back as the largest uint64, which every caller refuses as too large.
func ParseTime(value any) (seconds uint64, ok bool) {
	switch v := value.(type) {
	case int64:
		return uint64(v), v >= 0
	case int:
		return uint64(v), v >= 0
	case string:
		return parseTTL(v)
	}
	return 0, false
}

// bare is the detail of an error without the "line N: " in front: the single values of the interface have no lines.
func bare(err *Error) error {
	_, detail, found := strings.Cut(err.Detail, ": ")
	if !found {
		detail = err.Detail
	}
	return errors.New(detail)
}

// ParseNameText reads a name as a master file writes it: absolute with a final dot, @ for the origin, otherwise relative to it. origin
// is nil when there is none.
func ParseNameText(text string, origin *dns.Name) (dns.Name, error) {
	name, err := resolveName(text, origin, 1)
	if err != nil {
		return dns.Name{}, bare(err)
	}
	return name, nil
}

// ParseRdataText reads one value of type rtype from its text form ("10 mail", "192.0.2.1", `"a" "b"`). Names are relative to origin.
func ParseRdataText(rtype uint16, text string, origin *dns.Name) (dns.Rdata, error) {
	entries, err := tokenize(text)
	if err != nil {
		return nil, bare(err)
	}
	if len(entries) != 1 || len(entries[0].tokens) == 0 {
		return nil, errors.New("rdata is one value on one line")
	}
	rd, err := parseRdata(rtype, entries[0].tokens, origin, 1)
	if err != nil {
		return nil, bare(err)
	}
	return rd, nil
}
