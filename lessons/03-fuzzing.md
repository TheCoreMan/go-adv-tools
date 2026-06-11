# Fuzzing

Use this lesson to show how fuzzing finds crashes and edge cases in code that handles structured input.

The target for this exercise is the PGN parser. PGN is a good fuzzing target because it is external text input with a real grammar: tags, move numbers, comments, results, and malformed games all create edge cases. The server reads PGN from a file, so parser robustness matters even though the parser comes from a third-party package.

## 1. Look at the fuzz target

Open `good/pgn_fuzz_test.go`.

The fuzz test creates a `pgn.PGNScanner` directly from arbitrary input:

```go
scanner := pgn.NewPGNScanner(strings.NewReader(input))
scanner.Next()
_, _ = scanner.Scan()
```

The important property is simple: arbitrary input should not panic. Invalid PGN is allowed to return an error. Fuzz tests usually start with this kind of safety property before checking deeper behavior.

## 2. Run normal tests

```sh
go test ./good
```

Expected output:

```text
ok  	github.com/orcasecurity/go-workshop-data-exercise/good
```

This runs the fuzz target's seed corpus once, like a normal test.

## 3. Run the fuzzer

```sh
go test ./good -run=^$ -fuzz=FuzzPGNParser
```

The fuzzer keeps running until interrupted. For a shorter classroom demo, set a time limit:

```sh
go test ./good -run=^$ -fuzz=FuzzPGNParser -fuzztime=30s
```

## 4. What to watch

Successful fuzzing output looks like:

```text
fuzz: elapsed: ...
PASS
ok  	github.com/orcasecurity/go-workshop-data-exercise/good
```

If fuzzing finds a crash, Go writes the failing input to `testdata/fuzz/FuzzPGNParser/...` and prints a command to reproduce it.

In this project, a short fuzzing run may find a real panic in the PGN library. That is a good lesson outcome: the fuzzer found malformed input that the parser should reject with an error instead of crashing.

## 5. Reproduce a failure

After a fuzz failure, run the normal test command:

```sh
go test ./good
```

Go automatically re-runs saved failing corpus entries. This makes fuzz failures easy to debug and prevents regressions once the bug is fixed.

## 6. Teaching point

Fuzzing is best at boundaries where bytes become structured data. In this project, the PGN parser is a better target than the HTTP handler or Kafka path because it is fast, isolated, deterministic, and directly exposed to messy input.

The lesson sequence is:

1. Identify PGN as an input boundary.
2. Seed the fuzzer with valid and invalid PGN.
3. Run the seed corpus with `go test ./good`.
4. Run fuzzing with `-fuzz=FuzzPGNParser`.
5. Explain that errors are acceptable, but panics and hangs are bugs.
6. Save and reproduce any failing input.
