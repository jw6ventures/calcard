package dav

import (
	"errors"
	"net/http"
	"strings"
)

// maxIfHeaderTaggedLists bounds the tagged lists one If header may carry. Each
// names a resource whose state is read to evaluate it, and a COPY or MOVE needs
// two; a header naming more is refused rather than read.
const maxIfHeaderTaggedLists = 64

// ifHeaderState is a request's If header read by the RFC 4918 §10.4.2
// grammar: its lists, grouped under the resource each group's tag names, and
// the lock tokens it submits, in the order they appear, each once.
//
// A token is submitted by its appearing in the header (§7.5, §10.4.1),
// whatever list it is in and whether or not that list holds, so a COPY or MOVE
// submits its source's and its destination's tokens alike; a tag decides which
// resource a list is evaluated against, not which locks its tokens are
// submitted for. A token that appears only after Not is not submitted. A
// header the grammar does not admit is malformed and submits nothing.
type ifHeaderState struct {
	groups    []ifListGroup
	malformed bool
	tokens    []string
	seen      map[string]struct{}
}

// ifListGroup is the lists one Resource-Tag applies to, or with an empty tag
// the No-tag-lists, which apply to the Request-URI.
type ifListGroup struct {
	tag   string
	lists [][]ifCondition
}

// ifCondition is one Condition of a List: a state token, or an entity tag
// with the bare opaque tag in entityTag, possibly negated by Not.
type ifCondition struct {
	negated    bool
	stateToken string
	entityTag  string
	weak       bool
}

func (state *ifHeaderState) add(token string) {
	if _, ok := state.seen[token]; ok {
		return
	}
	if state.seen == nil {
		state.seen = make(map[string]struct{})
	}
	state.seen[token] = struct{}{}
	state.tokens = append(state.tokens, token)
}

var errMalformedIfHeader = errors.New("malformed If header")

// parseIfHeaderState reads an If header value. A resource tag or state token
// is read up to its closing angle bracket, so parentheses in a URL neither open
// nor close a list, and an entity tag is read as the quoted string it is, so
// brackets, parentheses, angle brackets or words in it are its own. Not is
// matched in any case and negates only the condition right after it. An empty
// value is an absent header.
func parseIfHeaderState(header string) ifHeaderState {
	if strings.TrimSpace(header) == "" {
		return ifHeaderState{}
	}
	parser := ifHeaderParser{input: header}
	state, err := parser.parse()
	if err != nil {
		return ifHeaderState{malformed: true}
	}
	return state
}

type ifHeaderParser struct {
	input string
	pos   int
	state ifHeaderState
}

func (p *ifHeaderParser) parse() (ifHeaderState, error) {
	tagged := false
	for p.skipWhitespace(); p.pos < len(p.input); p.skipWhitespace() {
		switch p.input[p.pos] {
		case '<':
			if len(p.state.groups) > 0 && !tagged {
				return ifHeaderState{}, errMalformedIfHeader
			}
			tag, err := p.angleBracketed()
			if err != nil || len(p.state.groups) == maxIfHeaderTaggedLists {
				return ifHeaderState{}, errMalformedIfHeader
			}
			tagged = true
			p.state.groups = append(p.state.groups, ifListGroup{tag: tag})
		case '(':
			if len(p.state.groups) == 0 {
				p.state.groups = append(p.state.groups, ifListGroup{})
			}
			list, err := p.list()
			if err != nil {
				return ifHeaderState{}, err
			}
			group := &p.state.groups[len(p.state.groups)-1]
			group.lists = append(group.lists, list)
		default:
			return ifHeaderState{}, errMalformedIfHeader
		}
	}
	for _, group := range p.state.groups {
		if len(group.lists) == 0 {
			return ifHeaderState{}, errMalformedIfHeader
		}
	}
	if len(p.state.groups) == 0 {
		return ifHeaderState{}, errMalformedIfHeader
	}
	return p.state, nil
}

// list reads one List, from its "(" to its ")".
func (p *ifHeaderParser) list() ([]ifCondition, error) {
	p.pos++
	var conditions []ifCondition
	for {
		p.skipWhitespace()
		if p.pos < len(p.input) && p.input[p.pos] == ')' {
			p.pos++
			if len(conditions) == 0 {
				return nil, errMalformedIfHeader
			}
			return conditions, nil
		}
		condition, err := p.condition()
		if err != nil {
			return nil, err
		}
		conditions = append(conditions, condition)
	}
}

func (p *ifHeaderParser) condition() (ifCondition, error) {
	var condition ifCondition
	if len(p.input)-p.pos >= 3 && strings.EqualFold(p.input[p.pos:p.pos+3], "Not") {
		condition.negated = true
		p.pos += 3
		p.skipWhitespace()
	}
	if p.pos >= len(p.input) {
		return ifCondition{}, errMalformedIfHeader
	}
	switch p.input[p.pos] {
	case '<':
		token, err := p.angleBracketed()
		if err != nil {
			return ifCondition{}, err
		}
		condition.stateToken = token
		if !condition.negated {
			p.state.add(token)
		}
	case '[':
		etag, weak, err := p.entityTag()
		if err != nil {
			return ifCondition{}, err
		}
		condition.entityTag, condition.weak = etag, weak
	default:
		return ifCondition{}, errMalformedIfHeader
	}
	return condition, nil
}

// angleBracketed reads a Resource-Tag or a Coded-URL: a non-empty reference
// with no white space in it, between angle brackets.
func (p *ifHeaderParser) angleBracketed() (string, error) {
	end := strings.IndexByte(p.input[p.pos+1:], '>')
	if end <= 0 {
		return "", errMalformedIfHeader
	}
	value := p.input[p.pos+1 : p.pos+1+end]
	if strings.ContainsAny(value, " \t\r\n<") {
		return "", errMalformedIfHeader
	}
	p.pos += end + 2
	return value, nil
}

// entityTag reads "[" entity-tag "]", returning the opaque tag without its
// quotes and whether it is weak.
func (p *ifHeaderParser) entityTag() (string, bool, error) {
	i := p.pos + 1
	weak := strings.HasPrefix(p.input[i:], "W/")
	if weak {
		i += 2
	}
	if i >= len(p.input) || p.input[i] != '"' {
		return "", false, errMalformedIfHeader
	}
	closing := strings.IndexByte(p.input[i+1:], '"')
	if closing < 0 {
		return "", false, errMalformedIfHeader
	}
	end := i + 1 + closing
	if end+1 >= len(p.input) || p.input[end+1] != ']' {
		return "", false, errMalformedIfHeader
	}
	p.pos = end + 2
	return p.input[i+1 : end], weak, nil
}

func (p *ifHeaderParser) skipWhitespace() {
	for p.pos < len(p.input) && strings.IndexByte(" \t\r\n", p.input[p.pos]) >= 0 {
		p.pos++
	}
}

// parseIfHeader reads r's If header once per request: a write checks several
// targets against it, and the header can carry many thousands of tokens.
func (h *DavServer) parseIfHeader(r *http.Request) *ifHeaderState {
	requestState := davRequestStateFromContext(r.Context())
	if parsed := requestState.parsedIfHeader(); parsed != nil {
		return parsed
	}
	parsed := parseIfHeaderState(r.Header.Get("If"))
	requestState.setParsedIfHeader(&parsed)
	return &parsed
}

func (state *ifHeaderState) submitsLockToken(token string) bool {
	_, ok := state.seen[token]
	return ok
}

// firstLockToken is the first token the If header submits, or "".
func (state *ifHeaderState) firstLockToken() string {
	if len(state.tokens) == 0 {
		return ""
	}
	return state.tokens[0]
}
