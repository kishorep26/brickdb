// Package sql contains BrickDB's SQL lexer, abstract syntax tree and
// recursive-descent parser.
package sql

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// TokenKind classifies tokens.
type TokenKind int

// Token kinds.
const (
	TEOF TokenKind = iota
	TIdent
	TKeyword
	TNumber
	TString
	TOp
)

// Token is a lexical token.
type Token struct {
	Kind TokenKind
	Text string // keywords upper-cased, identifiers lower-cased unless quoted
	Pos  int    // byte offset in the input
}

func (t Token) String() string {
	switch t.Kind {
	case TEOF:
		return "end of input"
	case TString:
		return fmt.Sprintf("'%s'", t.Text)
	}
	return fmt.Sprintf("%q", t.Text)
}

var keywords = map[string]bool{}

func init() {
	for _, k := range strings.Fields(`SELECT FROM WHERE INSERT INTO VALUES UPDATE SET DELETE CREATE
		TABLE INDEX UNIQUE PRIMARY KEY NOT NULL AND OR ON JOIN INNER CROSS LEFT RIGHT OUTER
		ORDER BY GROUP HAVING ASC DESC LIMIT OFFSET AS DISTINCT TRUE FALSE IS IN BETWEEN
		LIKE BEGIN COMMIT ROLLBACK TRANSACTION WORK START EXPLAIN DROP IF EXISTS CHECKPOINT
		SHOW TABLES`) {
		keywords[k] = true
	}
}

// SyntaxError describes a lexing or parsing failure.
type SyntaxError struct {
	Pos int
	Msg string
}

// SQLState returns the PostgreSQL code for syntax errors.
func (e *SyntaxError) SQLState() string { return "42601" }

func (e *SyntaxError) Error() string {
	return fmt.Sprintf("syntax error at position %d: %s", e.Pos, e.Msg)
}

// Lex splits input into tokens, ending with a TEOF token.
func Lex(input string) ([]Token, error) {
	var toks []Token
	i := 0
	for i < len(input) {
		c := input[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < len(input) && input[i+1] == '-':
			for i < len(input) && input[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(input) && input[i+1] == '*':
			end := strings.Index(input[i+2:], "*/")
			if end < 0 {
				return nil, &SyntaxError{i, "unterminated comment"}
			}
			i += end + 4
		case isIdentStart(c):
			start := i
			for i < len(input) && isIdentPart(input[i]) {
				i++
			}
			word := input[start:i]
			if up := strings.ToUpper(word); keywords[up] {
				toks = append(toks, Token{TKeyword, up, start})
			} else {
				toks = append(toks, Token{TIdent, strings.ToLower(word), start})
			}
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRuneInString(input[i:])
			if !unicode.IsLetter(r) {
				return nil, &SyntaxError{i, fmt.Sprintf("unexpected character %q", r)}
			}
			start := i
			i += size
			for i < len(input) {
				if isIdentPart(input[i]) {
					i++
					continue
				}
				r, size := utf8.DecodeRuneInString(input[i:])
				if r == utf8.RuneError || (!unicode.IsLetter(r) && !unicode.IsDigit(r)) {
					break
				}
				i += size
			}
			toks = append(toks, Token{TIdent, strings.ToLower(input[start:i]), start})
		case c == '"':
			start := i
			i++
			var sb strings.Builder
			for {
				if i >= len(input) {
					return nil, &SyntaxError{start, "unterminated quoted identifier"}
				}
				if input[i] == '"' {
					if i+1 < len(input) && input[i+1] == '"' {
						sb.WriteByte('"')
						i += 2
						continue
					}
					i++
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if sb.Len() == 0 {
				return nil, &SyntaxError{start, "empty quoted identifier"}
			}
			toks = append(toks, Token{TIdent, sb.String(), start})
		case c >= '0' && c <= '9' || (c == '.' && i+1 < len(input) && input[i+1] >= '0' && input[i+1] <= '9'):
			start := i
			seenDot, seenExp := false, false
			for i < len(input) {
				d := input[i]
				switch {
				case d >= '0' && d <= '9':
					i++
				case d == '.' && !seenDot && !seenExp:
					seenDot = true
					i++
				case (d == 'e' || d == 'E') && !seenExp && i+1 < len(input):
					j := i + 1
					if input[j] == '+' || input[j] == '-' {
						j++
					}
					if j < len(input) && input[j] >= '0' && input[j] <= '9' {
						seenExp = true
						i = j
					} else {
						goto done
					}
				default:
					goto done
				}
			}
		done:
			if i < len(input) && isIdentStart(input[i]) {
				return nil, &SyntaxError{i, "invalid number"}
			}
			toks = append(toks, Token{TNumber, input[start:i], start})
		case c == '\'':
			start := i
			i++
			var sb strings.Builder
			for {
				if i >= len(input) {
					return nil, &SyntaxError{start, "unterminated string literal"}
				}
				if input[i] == '\'' {
					if i+1 < len(input) && input[i+1] == '\'' {
						sb.WriteByte('\'')
						i += 2
						continue
					}
					i++
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			toks = append(toks, Token{TString, sb.String(), start})
		default:
			start := i
			two := ""
			if i+1 < len(input) {
				two = input[i : i+2]
			}
			switch two {
			case "<=", ">=", "<>", "!=", "||":
				toks = append(toks, Token{TOp, two, start})
				i += 2
				continue
			}
			if strings.IndexByte("=<>+-*/%(),;.", c) >= 0 {
				toks = append(toks, Token{TOp, string(c), start})
				i++
				continue
			}
			return nil, &SyntaxError{i, fmt.Sprintf("unexpected character %q", c)}
		}
	}
	return append(toks, Token{TEOF, "", len(input)}), nil
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool { return isIdentStart(c) || (c >= '0' && c <= '9') }
