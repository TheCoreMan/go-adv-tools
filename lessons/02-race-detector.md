# Race Detector

Use this lesson to show that normal tests can pass even when concurrent code has a data race.

## 1. Run the test normally

```sh
go test ./good
```

Expected output:

```text
ok  	github.com/orcasecurity/go-workshop-data-exercise/good
```

The test passes because the normal test runner does not detect unsynchronized shared memory access.

## 2. Run the same test with the race detector

```sh
go test -race ./good
```

Expected output includes:

```text
WARNING: DATA RACE
Read at ...
Previous write at ...
    github.com/orcasecurity/go-workshop-data-exercise/good.intentionallyRacyCounter
```

The command should fail with a message like:

```text
testing.go:...: race detected during execution of test
FAIL
```

## 3. Optional HTTP demo

Start the app and hit the intentionally racy endpoint:

```sh
go run -race ./good
curl 'http://localhost:8080/api/game/chess?race=1'
```

Expected output from the running server includes `WARNING: DATA RACE`.

## 4. Teaching point

The race is in `intentionallyRacyCounter`: two goroutines increment the same package-level counter without synchronization. Fix it with a `sync.Mutex`, `sync/atomic`, or by avoiding shared mutable state.
