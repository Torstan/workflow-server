package condition

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"unicode"

	"workflowmvp/workflow/internal/resolver"
)

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokExpr
	tokString
	tokNumber
	tokBool
	tokNull
	tokEq
	tokNe
	tokGT
	tokGE
	tokLT
	tokLE
	tokAnd
	tokOr
	tokNot
	tokLParen
	tokRParen
)

type token struct {
	kind tokenKind
	text string
}

type lexer struct {
	s string
	i int
}

func (l *lexer) next() (token, error) {
	for l.i < len(l.s) && unicode.IsSpace(rune(l.s[l.i])) {
		l.i++
	}
	if l.i >= len(l.s) {
		return token{kind: tokEOF}, nil
	}
	rest := l.s[l.i:]
	for _, op := range []struct {
		s string
		k tokenKind
	}{{"&&", tokAnd}, {"||", tokOr}, {"==", tokEq}, {"!=", tokNe}, {">=", tokGE}, {"<=", tokLE}, {">", tokGT}, {"<", tokLT}, {"!", tokNot}, {"(", tokLParen}, {")", tokRParen}} {
		if strings.HasPrefix(rest, op.s) {
			l.i += len(op.s)
			return token{op.k, op.s}, nil
		}
	}
	if strings.HasPrefix(rest, "${") {
		end := strings.Index(rest, "}")
		if end < 0 {
			return token{}, fmt.Errorf("unterminated expression")
		}
		l.i += end + 1
		if end == 2 {
			return token{tokString, "${}"}, nil
		}
		return token{tokExpr, rest[2:end]}, nil
	}
	if rest[0] == '"' || rest[0] == '\'' {
		q := rest[0]
		j := 1
		for j < len(rest) && rest[j] != q {
			if rest[j] == '\\' {
				j++
			}
			j++
		}
		if j >= len(rest) {
			return token{}, fmt.Errorf("unterminated string")
		}
		raw := rest[:j+1]
		l.i += j + 1
		if q == '\'' {
			return token{tokString, raw[1:j]}, nil
		}
		var s string
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			return token{}, err
		}
		return token{tokString, s}, nil
	}
	j := 0
	for j < len(rest) && !unicode.IsSpace(rune(rest[j])) && !strings.ContainsRune("()=!<>|&", rune(rest[j])) {
		j++
	}
	if j == 0 {
		return token{}, fmt.Errorf("unexpected token near %q", rest)
	}
	w := rest[:j]
	l.i += j
	if w == "true" || w == "false" {
		return token{tokBool, w}, nil
	}
	if w == "null" {
		return token{tokNull, w}, nil
	}
	if _, err := strconv.ParseFloat(w, 64); err == nil {
		return token{tokNumber, w}, nil
	}
	return token{}, fmt.Errorf("unsupported literal %q", w)
}

type parser struct {
	toks []token
	pos  int
	ctx  resolver.Context
}

type Expression struct {
	tokens []token
}

func Tokenize(expression string) (Expression, error) {
	if strings.TrimSpace(expression) == "" {
		return Expression{}, nil
	}
	l := lexer{s: expression}
	var toks []token
	for {
		t, err := l.next()
		if err != nil {
			return Expression{}, err
		}
		toks = append(toks, t)
		if t.kind == tokEOF {
			return Expression{tokens: toks}, nil
		}
	}
}

func (e Expression) ReferencedTasks() []string {
	var keys []string
	for _, t := range e.tokens {
		if t.kind == tokExpr {
			if key, _, ok := resolver.SplitPath(t.text); ok && key != "" {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

func (e Expression) Evaluate(ctx resolver.Context) (bool, error) {
	if len(e.tokens) == 0 {
		return true, nil
	}
	p := parser{toks: e.tokens, ctx: ctx}
	v, err := p.parseOr()
	if err != nil {
		return false, err
	}
	if p.peek().kind != tokEOF {
		return false, fmt.Errorf("unexpected token %q", p.peek().text)
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("condition result is %T, want bool", v)
	}
	return b, nil
}
func (p *parser) peek() token { return p.toks[p.pos] }
func (p *parser) take() token { t := p.peek(); p.pos++; return t }
func (p *parser) parseOr() (any, error) {
	a, e := p.parseAnd()
	if e != nil {
		return nil, e
	}
	for p.peek().kind == tokOr {
		p.take()
		ab, ok := a.(bool)
		if !ok {
			return nil, fmt.Errorf("left side of || is not bool")
		}
		b, e := p.parseAnd()
		if e != nil {
			return nil, e
		}
		bb, ok := b.(bool)
		if !ok {
			return nil, fmt.Errorf("right side of || is not bool")
		}
		a = ab || bb
	}
	return a, nil
}
func (p *parser) parseAnd() (any, error) {
	a, e := p.parseUnary()
	if e != nil {
		return nil, e
	}
	for p.peek().kind == tokAnd {
		p.take()
		ab, ok := a.(bool)
		if !ok {
			return nil, fmt.Errorf("left side of && is not bool")
		}
		b, e := p.parseUnary()
		if e != nil {
			return nil, e
		}
		bb, ok := b.(bool)
		if !ok {
			return nil, fmt.Errorf("right side of && is not bool")
		}
		a = ab && bb
	}
	return a, nil
}
func (p *parser) parseUnary() (any, error) {
	if p.peek().kind == tokNot {
		p.take()
		v, e := p.parseUnary()
		if e != nil {
			return nil, e
		}
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("! operand is not bool")
		}
		return !b, nil
	}
	return p.parseCompare()
}
func (p *parser) parseCompare() (any, error) {
	a, e := p.parsePrimary()
	if e != nil {
		return nil, e
	}
	k := p.peek().kind
	if k < tokEq || k > tokLE {
		return a, nil
	}
	p.take()
	b, e := p.parsePrimary()
	if e != nil {
		return nil, e
	}
	return compare(a, b, k)
}
func (p *parser) parsePrimary() (any, error) {
	t := p.take()
	switch t.kind {
	case tokLParen:
		v, e := p.parseOr()
		if e != nil {
			return nil, e
		}
		if p.take().kind != tokRParen {
			return nil, fmt.Errorf("missing )")
		}
		return v, nil
	case tokExpr:
		return resolver.Lookup(t.text, p.ctx)
	case tokString:
		return t.text, nil
	case tokNumber:
		v, _ := strconv.ParseFloat(t.text, 64)
		return v, nil
	case tokBool:
		return t.text == "true", nil
	case tokNull:
		return nil, nil
	default:
		return nil, fmt.Errorf("unexpected token %q", t.text)
	}
}
func compare(a, b any, k tokenKind) (bool, error) {
	if k == tokEq || k == tokNe {
		eq := reflect.DeepEqual(a, b)
		if k == tokNe {
			return !eq, nil
		}
		return eq, nil
	}
	af, aok := a.(float64)
	bf, bok := b.(float64)
	if aok && bok {
		switch k {
		case tokGT:
			return af > bf, nil
		case tokGE:
			return af >= bf, nil
		case tokLT:
			return af < bf, nil
		case tokLE:
			return af <= bf, nil
		}
	}
	as, aok := a.(string)
	bs, bok := b.(string)
	if aok && bok {
		switch k {
		case tokGT:
			return as > bs, nil
		case tokGE:
			return as >= bs, nil
		case tokLT:
			return as < bs, nil
		case tokLE:
			return as <= bs, nil
		}
	}
	return false, fmt.Errorf("cannot compare %T and %T", a, b)
}
