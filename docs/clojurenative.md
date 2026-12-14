# kmet/mcp on ClojureNative (jank)

Status: **stdio transport runs natively**; HTTP, SSE, OAuth and the client
façade are not ported. Investigation for `kmetia-51s.7`.

## What runs

`transport.cljc` and `transport/stdio.cljc` load on jank and on the JVM/bb
(shared `.cljc`, behavior unchanged on the JVM). `test/native_stdio.jank`
drives the real stdio transport against a child process (the line-framing
fixture server from the `net` checkout):

    cd mcp && jank --module-path src:test:../net/src:../host/src run test/native_stdio.jank

It covers request/response with multi-byte text, MCP error mapping,
timeout (with the `notifications/cancelled` the transport sends), cancel
signal, progress callbacks, server `ping`, `subscriptions/listen`
(ack, stop, release on close), process death with the stderr tail, and
kill-on-close of a child that ignores SIGTERM.

## Decision: transport rewrite, not a channel adapter

core.async is used in exactly two places, both in the **legacy HTTP+SSE
binding**: the `alts!!` wait loop in `transport.cljc` (`wait-for-response`)
and the `chan`/`put!`/`close!` reader in `transport/http.clj`. The stdio
and streamable-HTTP transports never touch a channel.

A channel adapter (a `chan`/`alts!!` shim over `kmet.host.concurrent`) was
not needed: `kmet.net.jsonrpc` (native port) already routes responses
through per-request promises and `concurrent/deref-signal` supplies the
timeout and cancel wait. The SSE binding's wait loop needed one host primitive: a *timed,
signal-aware take*. `kmet.host.concurrent/take-timeout!` (host `f8056b1`,
shared contract test on both hosts) is that primitive, and
`wait-for-response` now takes its slices through `take-slice`: `alts!!`
over a channel on the JVM, `take-timeout!` over a queue on jank. The loop
itself is shared and tested natively (`test/native_stdio.jank`). Only the
reader that fills the queue (`drain-sse-stream` in `transport/http.clj`)
still uses core.async. No general core.async emulation is warranted.

## Changes needed in the JVM code (done)

- `transport.clj`/`stdio.clj` renamed to `.cljc`; the core.async require sits
  behind `#?(:default ...)` and `wait-for-response` slices through `take-slice`.
- `(catch Exception ...)` → `(catch #?(:jank :default :default Exception) ...)`
  (and `cpp/jank.runtime.object_ref` where `ex-data` is read).
- `(Object.)` req-lock → `(atom nil)` on jank (the lock is only taken by
  `client.clj`, which is not ported).
- `try/catch/finally` in `listen!` and `request!` became compute-then-clean-up
  (jank cannot combine `finally` with a catch). The catch is `Throwable` on
  the JVM so the cleanup guarantee a `finally` gave is preserved.

## Gaps

| Area | Blocker | Size |
|---|---|---|
| `client.clj` (845 lines) | `locking` on `:req-lock` (jank has no `locking`; use the FIFO promise chain from `jsonrpc.jank`), `Thread/sleep`, requires `transport/http` (and through it `auth`) | medium: split the HTTP requires behind `#?(:jank ...)` first |
| `transport/http.clj` (922) | `io/reader` + `.readLine` over response bodies (use `net.sse/stream-loop`, which already takes native chunk sources), `java.util.Base64` (no native codec yet, ~20 lines of C++), `java.net.URI.` for the SSE endpoint URL, `locking` | medium |
| legacy SSE binding | the reader in `drain-sse-stream` (`async/chan`, `put!`, `close!`) must feed a `concurrent/queue` instead | small once `http.clj` is ported |
| `auth.clj` (1334) | JWT/OAuth live in `net` (`jwt.clj`, `oauth.clj`, not ported), MessageDigest/SecureRandom/Base64, local callback server | large; not needed for stdio servers |
| `listen!` against single-threaded servers | none — but a server that cannot answer while a subscription is open stalls other requests (true on the JVM too) | n/a |

Other behavior differences of the native `jsonrpc` (see its ns docstring):
messages are byte strings, `connect-io` replaces `connect-streams`, the
reader and stderr drain are host workers (an unclosed connection leaves
workers alive at exit — `kmetia-v59`; always `close!`), and a blank line in
line-delimited mode is skipped silently.

Prerequisite found on the way: writing to a dead child killed the whole
process with SIGPIPE; fixed in `host` (`bc3c7c4`).
