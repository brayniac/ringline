# Vendored crates

`cache-core` and `segcache` are copies of the crates of the same names from
brayniac/crucible, licensed MIT OR Apache-2.0 like the rest of this repository
(`LICENSE-MIT`, `LICENSE-APACHE` at the root). They are vendored because
crucible is not public, so a git dependency cannot be fetched by a public clone,
and the crates are not published on crates.io.

Only `ringline-bench` uses them, through a path dependency on `segcache`, for
`bench-server --protocol segcache` (`ringline-bench/src/servers/segcache.rs`).

The root `Cargo.toml` lists both directories under `[workspace] exclude`, so
`--workspace` builds, tests and clippy runs skip them. They are compiled only as
dependencies of `ringline-bench`. Cargo prints their rustc warnings, but
`cargo clippy -- -D warnings` applies clippy and `-D warnings` only to
workspace members, so warnings in the vendored code do not fail those jobs; a
lint that is an error by default does. Their own tests do not run in CI.

The copies are unmodified from the June 2026 vendoring (ringline commit
`938a50a3` on the `bench/fair-throughput` branch, version `0.4.2-alpha.0`).
Edit them here only to keep `ringline-bench` building; a change to the cache
itself belongs upstream first.

## crucible-cache-core

`crucible-cache-core` is a second, newer copy of crucible's `cache/core`,
taken at brayniac/crucible commit `e5b2ccf` (December 2026, version
`0.4.2-alpha.0`). The cachebench servers use it, through `cachebench-core`
(`cachebench/core`), for `MultiChoiceHashtable` and its `KeyVerifier`. It is
a separate copy because the copy above is older (its hashtable lacks later
fixes, among them the slot re-read in `verify_slot` that stops a concurrent
publish from reporting a live key absent), and updating that one would
change the engine under `bench-server --protocol segcache`.

Only its `Cargo.toml` differs from upstream, and the `benches`, `fuzz` and
`tests` directories were not copied:

- the package is renamed `crucible-cache-core` (library name still
  `cache_core`), because two path packages named `cache-core` at the same
  version cannot share one lockfile; `cachebench-core` depends on it with
  `package = "crucible-cache-core"`;
- workspace inheritance is replaced by explicit values;
- the optional `loom` and `shuttle` dependencies, the dev-dependencies and
  the `[[bench]]` target are removed. The `loom` and `shuttle` features stay
  as empty features so the source's cfgs stay declared; enabling them does
  not build.

The root `Cargo.toml` excludes it like the other two. bench-multiring, a
workspace of its own, reaches it through `cachebench-core` too.
