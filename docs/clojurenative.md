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
and the `chan`/`put!`/`close!` reader in `transport/http.cljc`. The stdio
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
reader that fills the queue (`drain-sse-stream` in `transport/http.cljc`)
chooses its channel by host: core.async on the JVM, a `concurrent/queue` on
jank (kmetia-59b). No general core.async emulation is warranted.

## Changes needed in the JVM code (done)

- `transport.clj`/`stdio.clj` renamed to `.cljc`; the core.async require sits
  behind `#?(:default ...)` and `wait-for-response` slices through `take-slice`.
- `(catch Exception ...)` → `(catch #?(:jank :default :default Exception) ...)`
  (and `cpp/jank.runtime.object_ref` where `ex-data` is read).
- `(Object.)` req-lock → `(atom nil)` on jank (`client.cljc` takes it with
  `with-req-lock`).
- `try/catch/finally` in `listen!` and `request!` became compute-then-clean-up
  (jank cannot combine `finally` with a catch). The catch is `Throwable` on
  the JVM so the cleanup guarantee a `finally` gave is preserved.

## Gaps

| Area | Status |
|---|---|
| `client.cljc`, `transport/http.cljc` | **Ported** (kmetia-59b). Shared `.cljc`; host seams are reader conditionals. The request lock is the FIFO promise chain (`with-req-lock`: an atom holding the tail promise on jank, `locking` on the JVM), `Thread/sleep` is `concurrent/sleep!`, Base64 is `kmet.host.base64`, the SSE endpoint origin is a regex instead of `java.net.URI`, response bodies are read with a native line reader over `net.http/read-chunk!`, and the legacy SSE reader hands messages over a `concurrent/queue` instead of a core.async channel (the JVM keeps core.async). Tested against a loopback server (`test/fixtures/mcp_http_server.py`, `test/native_http.jank`). |
| `auth.clj` (1334) | Not ported. JWT/OAuth live in `net` (`jwt.clj`, `oauth.clj`), plus MessageDigest/SecureRandom, and a local callback server. HTTP servers that need OAuth are out of reach natively; a static `:auth-headers` fn works. |
| HTTP timeouts | `timeout-exception?` classifies JVM exception classes by name; natively the net layer fails with its own `ex-info`, so a transport timeout shows as the raw error. The request deadline itself (`await-result`) is unchanged. |
| `listen!` stop | The JVM interrupts the reader thread; natively `stop!` closes the response, which makes the next `read-chunk!` end the stream (`http/close!` signals the reader, which polls). |
| `listen!` against single-threaded servers | A server that cannot answer while a subscription is open stalls other requests (true on the JVM too). |

Other behavior differences of the native `jsonrpc` (see its ns docstring):
messages are byte strings, `connect-io` replaces `connect-streams`, the
reader and stderr drain are host workers (an unclosed connection leaves
workers alive at exit — `kmetia-v59`; always `close!`), and a blank line in
line-delimited mode is skipped silently.

Prerequisite found on the way: writing to a dead child killed the whole
process with SIGPIPE; fixed in `host` (`bc3c7c4`).
