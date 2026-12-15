// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package redact is defense in depth for the agent's own log and spans:
// it replaces what looks like a credential in text nvsnap writes itself
// (an error that names a signed URL, a flag's value).
//
// It is not what keeps a workload's or a tool's text off the node: no
// list of credential shapes is complete, so the agent's typed sinks take
// only report.Safe and a tool's output goes to the tool log on the node
// (docs/design/FAILURE-VISIBILITY.md). This package guards only logrus
// and the span exporter, which are untyped.
//
// String replaces, in one pass of each rule, every rule linear in the
// text: a private key block; a YAML block scalar (| or >) under a key that
// names a secret, its lines whole; an Authorization or Cookie header's
// value (its quoted value whole when the key is quoted); a Bearer or Basic
// credential; a URL's userinfo (to the last "@" before its host, as
// net/url splits it), and its query and fragment; the value after a key
// that names a secret (key: v, key=v, quoted, with escaped quotes in it,
// ” in single quotes, or bare, after any YAML anchor or tag); the value
// after a flag that names a secret (--password v); and tokens of known
// shapes. A line may end in "\n" or "\r\n".
//
// What it does not cover:
//   - a value on a line after its key other than a YAML block scalar's,
//     such as a YAML sequence under a secret key or an indented JSON array
//     or object under one (an HTTP header map logged as indented JSON
//     keeps a Cookie value on the line after its key; a Bearer or Basic
//     credential there is still caught by its own rule);
//   - a short flag's value (-p v): only a flag whose name ends in a
//     secret word is taken.
//
// What it masks that is not a secret:
//   - after a flag that names a secret, the next token, whatever it is
//     unless it is itself a flag that names a secret: a flag naming no
//     secret when the value is missing (--password --user), or a
//     positional argument after a boolean flag (--no-auth /path);
//   - after a key with an empty value (--token= x, "password:" then a
//     line), the next token;
//   - after "- key: |" in a YAML list item, the item's sibling keys (the
//     block runs to the next line indented no further than the "-").
package redact

import (
	"encoding/json"
	"io"
	"regexp"
	"strings"
	"sync/atomic"
)

// Mark replaces what String removes.
const Mark = "[REDACTED]"

// headerNames are the headers whose value is a credential.
const headerNames = `(?:(?:proxy-)?authorization|set-cookie|cookie)`

// secretWords end a key that names a secret (HF_TOKEN, api-key,
// password). Not "tokens": max_tokens names no secret. The one list, in
// every syntax: a key's value in text, a flag's, a YAML block scalar's,
// and a logrus field's (secretFieldRE).
const secretWords = `(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|credentials?|auths?|authorization|cookies?|api[_-]?keys?|access[_-]?keys?|account[_-]?keys?|private[_-]?keys?|secret[_-]?keys?|signature)`

// yamlProps are a YAML value's anchor (&a) and tag (!!str) before it.
const yamlProps = `(?:[&!][^\s,]*[ \t]+)*`

// A key on its own line or in a sequence can precede a block scalar
// or a plain value. YAML allows more than one space after each "-".
const yamlSecretKey = `(?im)^([ \t]*)((?:-[ \t]+)*["']?[\w.-]*` + secretWords + `["']?[ \t]*:[ \t]+` + yamlProps + `)`

// JSON whitespace can itself be quoted in a log message.
const quotedSpace = `(?:\s|\\+[rnt])*`

// singleQuoted is a single-quoted value: \' and YAML's ” inside it.
const singleQuoted = `'(?:[^'\\]|\\.|'')*'?`

var (
	pemRE = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?s:.*?)(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\z)`)
	// qheaderRE is a header named by a quoted key (JSON, a dict): its
	// quoted value whole, or the rest of the line.
	qheaderRE = regexp.MustCompile(`(?i)(["']` + headerNames + `["']\s*[:=]\s*)("(?:[^"\\]|\\.)*"?|` + singleQuoted + `|[^\r\n]*)`)
	// Match the header from its first label. A flag assignment
	// with "=" can have a quoted value spanning multiple lines. A
	// colon introduces a header after an unquoted leading dash.
	headerRE = regexp.MustCompile(`(?im)((?:^|[^\w-])(?:\w+-)*` + headerNames + `\s*[:=]|(?:^|[^\w"'-])--?` + headerNames + `\s*:)(\s*)[^\r\n]*`)
	// A masked argument may itself end with an auth scheme. In
	// --auth Bearer x the next token must also be masked.
	schemeEndRE = regexp.MustCompile(`\b(?:(?i:bearer)|Basic)$`)
	bearerRE    = regexp.MustCompile(`\b((?i:bearer)|Basic)\s+[A-Za-z0-9._~+/=-]+`)
	userRE      = regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)[^\s/?#]+@`)
	queryRE     = regexp.MustCompile(`(?i)(\b[a-z][a-z0-9+.-]*://[^\s?#"'<>]*)[?#][^\s"'<>]*`)
	// A single-quoted dictionary in a JSON message can end before
	// its value closes. If a JSON credential key follows inside that
	// span, the next apostrophe may be part of the other credential.
	mixedFieldRE = regexp.MustCompile(`(?i)(` + secretWords + `'[ \t]*:[ \t]*)'(?:[^'\r\n]|'')*,[ \t]*\\*"[\w.-]*` + secretWords + `\\*"[ \t]*:[^\r\n]*`)
	// Match the key suffix in JSON embedded in another string, e.g.
	// {\"password\":\"...\"}. Do this before splitting flags or fields.
	escapedKeyRE = regexp.MustCompile(`(?i)` + secretWords + `\\+["']` + quotedSpace + `[:=]` + quotedSpace)
	keyRE        = regexp.MustCompile(`(?i)([\w.-]*` + secretWords + `["']?\s*[:=]\s*` + yamlProps + `)(\[REDACTED\]|"(?:[^"\\]|\\.)*"?|` + singleQuoted + `|[^\s,;&"'}\]]+)`)
	// A bare flag or an empty assignment also masks the next argument.
	secretFlagRE = regexp.MustCompile(`(?i)^--?[\w.-]*` + secretWords + `[:=]?$`)
	// Flag and environment assignments have the same quoting rules.
	// Punctuation inside a password does not end the value.
	secretAssignRE = regexp.MustCompile(`(?i)^["'\[(]*(?:--?[\w.-]*` + secretWords + `:|[\w.-]*` + secretWords + `[ \t]*=)`)
	// The suffix in an Azure storage connection string is a separate field.
	endpointRE = regexp.MustCompile(`(?i);EndpointSuffix=[a-z0-9.-]+$`)
	// Inside a JSON string, only an unescaped quote ends the field.
	jsonTailRE = regexp.MustCompile(`^(?:[^"\\]|\\.)*`)
	// quotedValueRE is a flag's quoted value, from its opening quote.
	quotedValueRE = regexp.MustCompile(`^(?:"(?:[^"\\]|\\.)*"?|` + singleQuoted + `)`)
	// blockRE is a YAML block scalar's header under a key that names a
	// secret: its indent, then the key.
	blockRE = regexp.MustCompile(yamlSecretKey + `[|>][-+0-9]*[ \t]*(?:#[^\r\n]*)?\r?$`)
	// Commas, spaces and semicolons are part of a plain YAML scalar.
	// Keep quoted and block values for their respective rules.
	plainRE = regexp.MustCompile(yamlSecretKey + `[^\s"'|>!&][^\r\n]*`)
	// A flow mapping's plain value ends at a comma or brace. Also
	// mask a whole single-line list or map under the secret key.
	flowValueRE = regexp.MustCompile(`(?i)([{,][ \t]*["']?[\w.-]*` + secretWords + `["']?[ \t]*:[ \t]*` + yamlProps +
		`)(?:\[[^\[\]\r\n]*\]|\{[^{}\r\n]*\}|[^\s"'|>!&\[{}][^,}\r\n]*)`)
	tokenRE = regexp.MustCompile(`\b(?:hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|nvapi-[\w-]{20,}|sk-[\w-]{20,}|xox[abprs]-[\w-]{10,}|AKIA[0-9A-Z]{16}|eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,})`)
)

// String is s with what looks like a credential replaced by Mark.
func String(s string) string {
	if s == "" || identity.Load() {
		return s
	}
	s = pemRE.ReplaceAllString(s, Mark)
	if strings.Contains(s, "'") && strings.Contains(s, `"`) {
		s = mixedFieldRE.ReplaceAllString(s, "${1}'"+Mark+"'")
	}
	s = escapedValues(s)
	s = blockScalars(s)
	s = plainRE.ReplaceAllString(s, "${1}${2}"+Mark)
	s = flowValueRE.ReplaceAllString(s, `${1}"`+Mark+`"`)
	s = qheaderRE.ReplaceAllStringFunc(s, quoted(qheaderRE))
	s = headerRE.ReplaceAllString(s, "${1}${2}"+Mark)
	s = userRE.ReplaceAllString(s, "${1}"+Mark+"@")
	s = queryRE.ReplaceAllString(s, "${1}?"+Mark)
	// An empty --flag= must not consume the name of the next flag
	// before we have masked its value.
	s = flagValues(s)
	// A scheme can precede a flag (--type Bearer --token x).
	// Mask its argument before this rule removes the flag's name.
	s = bearerRE.ReplaceAllString(s, "${1} "+Mark)
	s = keyRE.ReplaceAllStringFunc(s, quoted(keyRE))
	return tokenRE.ReplaceAllString(s, Mark)
}

// escapedValues keeps each escaped delimiter so the enclosing JSON
// remains readable. Consume each value once, including any key-like text
// inside it. A truncated string or a container hides the rest of the line.
func escapedValues(s string) string {
	if !strings.Contains(s, `\"`) && !strings.Contains(s, `\'`) {
		return s
	}
	var b strings.Builder
	for {
		m := escapedKeyRE.FindStringIndex(s)
		if m == nil {
			if b.Len() == 0 {
				return s
			}
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:m[1]])
		s = s[m[1]:]
		n := len(s) - len(strings.TrimLeft(s, `\`))
		if n > 0 && n < len(s) && (s[n] == '"' || s[n] == '\'') {
			delim := s[:n+1]
			b.WriteString(delim)
			b.WriteString(Mark)
			b.WriteString(delim)
			s = s[escapedStringEnd(s, n):]
			continue
		}
		b.WriteString(Mark)
		if strings.HasPrefix(s, Mark) {
			s = s[len(Mark):]
			continue
		}
		stops := ",}]\r\n"
		if strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[") {
			stops = "\r\n"
		}
		end := strings.IndexAny(s, stops)
		if end < 0 {
			return b.String()
		}
		s = s[end:]
	}
}

// With n backslashes before the opening quote, each original backslash
// becomes n+1 backslashes. Only an even number of original backslashes
// can precede a closing quote. An embedded quote may also precede a comma.
func escapedStringEnd(s string, n int) int {
	slashes := 0
	mixed := false
	for i := n + 1; i < len(s); i++ {
		if s[i] == '\r' || s[i] == '\n' {
			return i
		}
		if s[i] == '\\' {
			slashes++
			continue
		}
		if s[i] == s[n] {
			if slashes%(n+1) != n {
				break // a shallower quote belongs to the enclosing record
			}
			if slashes/(n+1)%2 == 0 {
				// Mixed quote styles can conceal the end of a
				// truncated value. Avoid consuming another field's
				// key and exposing the rest of its value.
				body := s[n+1 : i]
				if mixed && (keyRE.MatchString(body) || escapedKeyRE.MatchString(body)) {
					break
				}
				return i + 1
			}
		} else if s[i] == '"' || s[i] == '\'' {
			mixed = true
		}
		slashes = 0
	}
	// No unambiguous closing quote.
	if end := strings.IndexAny(s, "\r\n"); end >= 0 {
		return end
	}
	return len(s)
}

// StringSlice returns a redacted copy of xs. An argument can contain
// spaces. Mask the entire argument after a secret flag, or all of the
// value in a --flag=value argument.
func StringSlice(xs []string) []string {
	out := make([]string, len(xs))
	for i, x := range xs {
		if i > 0 && secretFlagRE.MatchString(strings.Trim(strings.TrimSpace(xs[i-1]), flagPunct)) {
			out[i] = Mark
		} else if flag := secretAssignRE.FindString(x); flag != "" {
			out[i] = flag + Mark
		} else {
			out[i] = String(x)
		}
	}
	return out
}

// flagValues replaces the value after each flag that names a secret
// (--password v): the next whitespace-separated token, whatever its first
// character, or its quoted value whole. A next token that is itself a flag
// naming a secret is not a value: it keeps its name and its own value is
// replaced in turn (--password --token v). A flag wrapped in quotes or
// list punctuation counts too ("--password v", ["--token", "v"]), except
// as a value: --token "--password v" masks the whole quoted value. One
// pass over s.
func flagValues(s string) string {
	var b strings.Builder
	object := strings.HasPrefix(strings.TrimSpace(s), "{") && json.Valid([]byte(s))
	pending := false // a secret argument is due
	scheme := false  // the previous masked argument ended with an auth scheme
	wrapped := false // that flag was in quotes or a list
	depth := 0       // YAML and JSON sequences separate arguments with commas
	for i := 0; i < len(s); {
		if strings.HasPrefix(s[i:], Mark) && !pending {
			b.WriteString(Mark)
			i += len(Mark)
			continue
		}
		if s[i] == '[' && (!pending || strings.HasPrefix(s[i:], "[-") && secretAssignRE.MatchString(s[i+1:])) {
			depth++
			b.WriteByte(s[i])
			i++
			continue
		}
		if s[i] == ']' && depth > 0 {
			depth--
			pending, scheme = false, false
			b.WriteByte(s[i])
			i++
			continue
		}
		flow := depth > 0
		if isSpace(s[i]) || s[i] == ',' && (!pending || wrapped || flow) || s[i] == '=' || s[i] == ':' ||
			!pending && strings.IndexByte(assignmentPunct, s[i]) >= 0 {
			b.WriteByte(s[i])
			i++
			continue
		}
		// A second flag may have its own assignment, even when the
		// previous flag has no value (--token --password="a b").
		if eq := secretAssignRE.FindString(s[i:]); eq != "" {
			// An opaque bearer token or a password can itself look
			// like an assignment. Conceal the name in that case.
			hide := scheme || pending && !strings.HasPrefix(strings.TrimLeft(eq, flagPunct), "-")
			scheme = false
			if !hide {
				b.WriteString(eq)
			}
			if object && !flow {
				// A shell scanner would take the closing quote as
				// the start of another fragment and lose later fields.
				i += len(eq)
				i += len(jsonTailRE.FindString(s[i:]))
				b.WriteString(Mark)
				pending = false
				continue
			}
			if k := strings.LastIndexAny(eq, `"'`); k >= 0 {
				_, n := maskedArgument(s[i+k:], flow, false)
				if hide {
					b.WriteByte(eq[k])
				}
				b.WriteString(Mark)
				b.WriteByte(eq[k])
				i += k + n
				// In ["--token=", "value"] the assignment ends
				// immediately before the argument's closing quote.
				pending = flow && k+n == len(eq)+1 && s[i-1] == eq[k]
				continue
			}
			i += len(eq)
			if i < len(s) && isSpace(s[i]) {
				// An empty assignment may have a separated value or be
				// followed by another flag. Mask either form.
				pending, wrapped = true, false
				next := strings.TrimLeft(s[i:], " \t\r\n\f\"'")
				if hide || strings.HasPrefix(next, "-") || strings.HasPrefix(next, "[-") {
					b.WriteString(Mark)
				}
				continue
			}
			value, n := maskedArgument(s[i:], flow, eq[0] == '(')
			if strings.EqualFold(eq, "AccountKey=") {
				value += endpointRE.FindString(s[i : i+n])
			}
			scheme = schemeEndRE.MatchString(s[i : i+n])
			pending = scheme || flow && strings.TrimSpace(s[i:i+n]) == ""
			b.WriteString(value)
			i += n
			continue
		}
		j := i
		for j < len(s) && !isSpace(s[j]) && (!flow || s[j] != ',' && s[j] != ']') &&
			(pending || s[j] != ',' && s[j] != ':' && s[j] != '=' && s[j] != '[' && strings.IndexByte(assignmentPunct, s[j]) < 0) {
			j++
		}
		tok := s[i:j]
		name := strings.Trim(tok, flagPunct)
		if pending && (s[i] == '"' || s[i] == '\'') {
			name = strings.Trim(quotedValueRE.FindString(s[i:]), flagPunct)
		}
		switch {
		case secretFlagRE.MatchString(name):
			if scheme {
				b.WriteString(Mark)
				scheme = false
			} else {
				b.WriteString(tok)
			}
			pending, wrapped = true, tok[0] != '-' || j < len(s) && s[j] == ','
		case pending:
			value, n := maskedArgument(s[i:], flow, wrapped)
			b.WriteString(value)
			j = i + n
			scheme = schemeEndRE.MatchString(s[i:j])
			pending = scheme
		default:
			b.WriteString(tok)
		}
		i = j
	}
	return b.String()
}

// A plain YAML sequence value can contain spaces. A shell argument can
// contain commas and adjacent quoted and unquoted fragments. Keep a
// quote around the marker if the argument started with one.
func maskedArgument(s string, flow, wrapped bool) (value string, consumed int) {
	i := 0
	for i < len(s) {
		c := s[i]
		if flow && (c == ',' || c == ']') || !flow && isSpace(c) {
			break
		}
		switch {
		case strings.HasPrefix(s[i:], Mark):
			i += len(Mark)
		case c == '\\' && i+1 < len(s):
			i += 2
		case (c == '"' || c == '\'') && (i == 0 || !wrapped || flow):
			i += len(quotedValueRE.FindString(s[i:]))
		default:
			i++
		}
	}
	if i > 0 && (s[0] == '"' || s[0] == '\'') {
		return s[:1] + Mark + s[:1], i
	}
	if wrapped && !flow {
		return maskWrapped(s[:i]), i
	}
	return Mark, i
}

// These can precede an assignment, but are part of a secret value.
const assignmentPunct = ";&{`"

// flagPunct is what may wrap a flag token in a quoted command line or a
// JSON or YAML list: quotes, brackets, parentheses, and a list's comma.
const flagPunct = `"'[](),`

// Keep the closing quote or bracket, excluding the marker's own "]".
func maskWrapped(tok string) string {
	tok = strings.TrimPrefix(tok, Mark)
	return Mark + tok[len(strings.TrimRight(tok, flagPunct)):]
}

// isSpace is whether c is whitespace as RE2's \s has it.
func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
}

// blockScalars replaces each YAML block scalar under a key that names a
// secret with Mark: its header's indicator, and every line after it that
// is blank or indented past the key's line.
func blockScalars(s string) string {
	ms := blockRE.FindAllStringSubmatchIndex(s, -1)
	if ms == nil {
		return s
	}
	var b strings.Builder
	at := 0
	for _, m := range ms {
		if m[0] < at {
			continue // inside the block before
		}
		indent := m[3] - m[2]
		b.WriteString(s[at:m[5]])
		b.WriteString(Mark)
		if s[m[1]-1] == '\r' {
			b.WriteByte('\r') // the header's CRLF line end, kept
		}
		at = m[1]
		for at < len(s) && s[at] == '\n' {
			end := strings.IndexByte(s[at+1:], '\n')
			if end < 0 {
				end = len(s) - at - 1
			}
			line := strings.TrimSuffix(s[at+1:at+1+end], "\r") // CRLF line ends as LF
			if t := strings.TrimLeft(line, " \t"); t != "" && len(line)-len(t) <= indent {
				break
			}
			at += 1 + end
		}
	}
	b.WriteString(s[at:])
	return b.String()
}

// quoted replaces a match of re (a key, then its value) with the key and
// Mark, in the value's quotes.
func quoted(re *regexp.Regexp) func(string) string {
	return func(m string) string {
		sub := re.FindStringSubmatch(m)
		switch v := sub[2]; {
		case strings.HasPrefix(v, `"`):
			return sub[1] + `"` + Mark + `"`
		case strings.HasPrefix(v, "'"):
			return sub[1] + "'" + Mark + "'"
		}
		return sub[1] + Mark
	}
}

// identity, when set, makes String return its input.
var identity atomic.Bool

// SetIdentityForTesting turns the redactor off (String returns its input,
// so the logrus hook, Writer and the span exporter pass text as it is)
// until the returned func is called. Only for tests that prove what keeps
// a sink clean is not the redactor.
func SetIdentityForTesting() (restore func()) {
	prev := identity.Swap(true)
	return func() { identity.Store(prev) }
}

// Writer is w, every write redacted (a write is taken as whole lines).
func Writer(w io.Writer) io.Writer { return redactingWriter{w} }

type redactingWriter struct{ w io.Writer }

func (r redactingWriter) Write(b []byte) (int, error) {
	if _, err := io.WriteString(r.w, String(string(b))); err != nil {
		return 0, err
	}
	return len(b), nil
}
