# Profiling the Go Server

Use this guide during the lesson to show how profiling is added, how to create load, and how to read the profiles.

## 1. Add the pprof import

Add this blank import to `good/server.go`:

```go
import (
	// existing imports...

	_ "net/http/pprof"
)
```

The blank import is the trick: importing `net/http/pprof` runs its package initialization, which registers profiling handlers on `http.DefaultServeMux`.

## 2. Start a profiling server

Because `good/server.go` uses its own `http.ServeMux` for the app server, start pprof on a separate local port:

```go
go func() {
	logger.Info("Starting pprof server", "addr", "localhost:6060")
	if err := http.ListenAndServe("localhost:6060", nil); err != nil {
		logger.Error("pprof server stopped", "error", err)
	}
}()
```

The `nil` handler matters. It tells `http.ListenAndServe` to use `http.DefaultServeMux`, where the blank import registered the `/debug/pprof/*` handlers.

Do not expose this port publicly in a real service. Keep it on `localhost` or protect it behind internal access controls.

## 3. Enable mutex and block sampling

CPU and heap profiles collect useful data by default. Mutex and block profiles need runtime sampling enabled:

```go
import "runtime"

runtime.SetMutexProfileFraction(1)
runtime.SetBlockProfileRate(1)
```

`SetMutexProfileFraction(1)` records every contended mutex event. `SetBlockProfileRate(1)` records blocking events. These settings are useful for a lesson, but they are usually too expensive to leave enabled all the time in production.

## 4. Run the app

Start Kafka if the exercise needs the full round trip:

```sh
docker compose up -d
```

Run the server:

```sh
go run ./good
```

The server now keeps running until interrupted. Use `-exit-immediate` when you want the old behavior of exiting after the demo request and Kafka round trip:

```sh
go run ./good -exit-immediate
```

## 5. Create load

Normal endpoint:

```sh
curl 'http://localhost:8080/api/game/chess'
```

Intentionally slow endpoint:

```sh
curl 'http://localhost:8080/api/game/chess?slow=1'
```

Generate repeated slow requests:

```sh
for i in {1..500}; do curl -s 'http://localhost:8080/api/game/chess?slow=1' > /dev/null; done
```

If you have `hey` installed, use it for a clearer server profiling demo:

```sh
hey -z 30s -c 2 'http://localhost:8080/api/game/chess?slow=1'
```

The slow path is intentionally wasteful and one request may take several seconds. It repeatedly builds strings with `+=`, repeatedly uses `fmt.Sprintf`, repeatedly uppercases the same data, and hashes the result so the work remains observable. That gives CPU and heap profiling something obvious to find.

Mutex contention endpoint:

1. Show where the lock is (and why this will create a lot of bad locks)

```sh
curl 'http://localhost:8080/api/game/chess?slow-lock=1'
```

Generate concurrent mutex contention:

```sh
hey -z 30s -c 20 'http://localhost:8080/api/game/chess?slow-lock=1'
```

The `slow-lock` path intentionally holds the server mutex while doing slow work. That is bad server design on purpose: concurrent requests queue behind the lock, which gives the mutex profile something obvious to show.

To see the mutex profile, run 

```sh
go tool pprof -nodefraction=0 'http://localhost:6060/debug/pprof/mutex'
```

Block profile endpoint:

```sh
curl 'http://localhost:8080/api/game/chess?block=1'
```

Generate concurrent channel blocking:

```sh
hey -z 30s -c 20 'http://localhost:8080/api/game/chess?block=1'
```

The `block` path intentionally sends through a one-slot channel and sleeps before receiving. Concurrent requests block on channel send, which gives the block profile something obvious to show.

## 6. Use the browser endpoints

Open:

```text
http://localhost:6060/debug/pprof/
```

Useful endpoints:

```text
http://localhost:6060/debug/pprof/goroutine?debug=1
http://localhost:6060/debug/pprof/heap
http://localhost:6060/debug/pprof/mutex
http://localhost:6060/debug/pprof/block
http://localhost:6060/debug/pprof/profile?seconds=30
http://localhost:6060/debug/pprof/trace?seconds=5
```

## 7. CPU profile

Run this while the slow endpoint is under load:

```sh
go tool pprof 'http://localhost:6060/debug/pprof/profile?seconds=30'
```

Useful `pprof` commands:

```text
top
top -cum
list intentionallySlowSummary
web
```

What to highlight:

- `top` shows where CPU time is spent directly.
- `top -cum` shows cumulative cost, which helps identify expensive callers.
- `list intentionallySlowSummary` connects samples back to source lines.
- The slow function should point students toward string concatenation, formatting, and allocation-heavy work.

## 8. Heap profile

Run this after generating slow requests:

```sh
go tool pprof 'http://localhost:6060/debug/pprof/heap'
```

Useful commands:

```text
top
top -cum
list intentionallySlowSummary
```

Heap profiles are good for showing allocation pressure. For this demo, the repeated string building should make allocation-heavy code visible.

## 9. Mutex profile

Run this while `?slow-lock=1` is under concurrent load:

```sh
go tool pprof 'http://localhost:6060/debug/pprof/mutex'
```

Useful commands:

```text
top
top -cum
list intentionallySlowLockedSummary
```

What to highlight:

- The profile is about time lost waiting for contended mutexes, not CPU burn.
- High request latency can happen even when CPU is not saturated.
- Holding a lock while doing slow work serializes otherwise independent requests.

## 10. Block profile

Run this while `?block=1` is under concurrent load:

```sh
go tool pprof 'http://localhost:6060/debug/pprof/block'
```

Useful commands:

```text
top
top -cum
list intentionallyBlockingQueue
```

What to highlight:

- The profile is about goroutines waiting on blocking operations.
- Channel sends, channel receives, selects, mutexes, and other synchronization points can appear here.
- In this demo, requests block because the one-slot queue is full.

## 11. Trace

Capture a short execution trace:

```sh
curl -o trace.out 'http://localhost:6060/debug/pprof/trace?seconds=5'
go tool trace trace.out
```

Use trace when you want to discuss goroutines, blocking, network activity, scheduler behavior, and request concurrency. CPU and heap profiles are usually easier starting points; trace is better once students understand the basic profile workflow.

## 12. A possible fix after profiling

After students identify `intentionallySlowSummary`, replace the repeated string concatenation with a `strings.Builder`, remove repeated `fmt.Sprintf`, and avoid repeating the same work thousands of times.

For the mutex demo, move slow work outside the lock and keep the critical section tiny.

For the block demo, remove the artificial queue bottleneck, increase worker capacity, or make backpressure explicit with timeouts and clear errors.

The lesson sequence is:

1. Observe slow requests.
2. Capture CPU and heap profiles.
3. Find `intentionallySlowSummary`.
4. Generate mutex contention and capture the mutex profile.
5. Generate channel blocking and capture the block profile.
6. Explain why each bottleneck is different.
7. Optimize one bottleneck at a time.
8. Capture profiles again and compare.
