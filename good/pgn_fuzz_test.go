package main

import (
	"strings"
	"testing"

	"gopkg.in/freeeve/pgn.v1"
)

func FuzzPGNParser(f *testing.F) {
	f.Add(`[Event "Casual Game"]
[Site "https://lichess.org/example"]
[Date "2026.06.11"]
[Round "-"]
[White "Ada"]
[Black "Grace"]
[Result "1-0"]

1. e4 e5 2. Nf3 Nc6 3. Bb5 a6 1-0
`)
	f.Add(`[Event "Malformed Game"]
[Result "*"]

1. e4 e5 2. ThisIsNotAMove *
`)
	f.Add("")

	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 64*1024 {
			t.Skip("keep the workshop fuzz target quick")
		}

		scanner := pgn.NewPGNScanner(strings.NewReader(input))
		scanner.Next()
		_, _ = scanner.Scan()
	})
}
