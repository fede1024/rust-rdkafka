# Changelog

## Unreleased

* Require `cmake` 0.1.55 or later for `cmake-build` to support Visual Studio 2026.

## v4.11.1+2.16.0 (2026-11-29)
* Forward `openssl-sys`'s `DEP_OPENSSL_INCLUDE` (together with sibling
  `lib64`/`lib` and `pkgconfig` directories) to librdkafka's `configure` when
  linking against a system OpenSSL, fixing builds where multiple OpenSSL
  versions are installed, such as Homebrew `openssl@3` and `openssl@4` on macOS
  ([#859]).
* Append system OpenSSL `-I`/`-L` flags after Cargo-built vendored dependency
  flags (`DEP_*_ROOT`) so system prefixes do not shadow vendored static
  libraries, and add a runtime `builtin.features` integration test ([#874]).
* Embed `README.md` directly in `src/lib.rs` via
  `#![doc = include_str!("../README.md")]` ([#872]).

[#859]: https://github.com/fede1024/rust-rdkafka/pull/859
[#872]: https://github.com/fede1024/rust-rdkafka/pull/872
[#874]: https://github.com/fede1024/rust-rdkafka/pull/874

## v4.11.0+2.16.0 (2026-11-21)
* Bump librdkafka to v2.16.0 ([#865]).
* Add the `RDKafkaErrorCode` variants that librdkafka added since v2.12.1:
  `InconsistentTopicId`, `MismatchedEndpointType`,
  `UnsupportedEndpointType`, `UnknownControllerId`, `InvalidRegistration`,
  `TransactionAbortable`, `InvalidRecordState`, `ShareSessionNotFound`,
  `InvalidShareSessionEpoch`, `FencedStateEpoch`, `InvalidVoterKey`,
  `DuplicateVoter`, `VoterNotFound`, `InvalidRegularExpression`,
  `StreamsInvalidTopology`, `StreamsInvalidTopologyEpoch`,
  `StreamsTopologyFenced`, and `ShareSessionLimitReached`.
* Build only the static C library (`librdkafka.a`) in mklove builds, skipping
  `librdkafka.so` and `librdkafka++` to shrink `OUT_DIR` and avoid symlinks
  ([#862]).

[#862]: https://github.com/fede1024/rust-rdkafka/pull/862
[#865]: https://github.com/fede1024/rust-rdkafka/pull/865

## v4.10.0+2.12.1 (2026-01-25)
* Bump librdkafka to v2.12.1.
* Fix build script for musl builds that require SASL ([#818])

[#818]: https://github.com/fede1024/rust-rdkafka/pull/818

## v4.9.0+2.10.0
* Add cargo enforcement of MSRV of 1.74.
* Bump librdkafka to v2.10.0.

## v4.7.0+2.2.0 (2023-11-07)

* Upgrade to librdkafka v2.3.0.
* Add cargo enforcement of MSRV of 1.61.

## v4.6.0+2.2.0 (2023-08-25)

* Upgrade to librdkafka v2.2.0.

## v4.5.0+1.9.2 (2023-06-09)

* Add support for the cluster mock API.

## v4.4.0+1.9.2 (2023-05-12)

* Add the `RDKafkaDeleteGroup` and `RDKafkaGroupResult` type aliases to the
  `types` module.

## v4.3.0+1.9.2 (2022-10-29)

* Upgrade to librdkafka v1.9.2.

* Support building outside of Cargo, where the `CARGO_MAKEFLAGS` environment
  variable is unlikely to be set. The build script would previously panic if
  `CARGO_MAKEFLAGS` was not set.

## v4.2.0+1.8.2 (2021-11-27)

* Upgrade to librdkafka v1.8.2.

## v4.1.0+1.7.0 (2021-10-16)

* Upgrade to librdkafka v1.7.0.

## v4.0.0+1.6.1 (2021-03-16)

* **Breaking change.** Mark the `RDKafkaErrorCode` enum as [non-exhaustive], so
  that future additions to the enum will not be considered breaking changes.

* Upgrade to librdkafka v1.6.1.

## v3.0.0+1.6.0 (2021-01-30)

* **Breaking change.** Rename `RDKafkaError` to `RDKafkaErrorCode`. This makes
  space for the new `RDKafkaError` type, which mirrors the `rd_kafka_error_t`
  type added to librdkafka in v1.4.0.

  This change was made to reduce long-term confusion by ensuring the types in
  rust-rdkafka map to types in librdkafka as directly as possible. The
  maintainers apologize for the difficulty in upgrading through this change.

* Upgrade to librdkafka v1.6.0.

* Enforce a minimum zstd-sys version of 1.4.19. This bumps the vendored version
  of libzstd to at least v1.4.8, which avoids a bug in libzstd v1.4.5 that could
  cause decompression failures ([edenhill/librdkafka#2672]).

## v2.1.1+1.5.3 (2021-01-05)

* Yanked due to an inadvertent breaking change.

## v2.1.0+1.5.0 (2020-08-02)

* Upgrade to librdkafka v1.5.0.

## v2.0.0+1.4.2 (2020-07-08)

* Start separate changelog for rdkafka-sys.

* Upgrade to librdkafka v1.4.2.

* Correct several references to `usize` in the generated bindings to `size_t`.

[edenhill/librdkafka#2672]: https://github.com/edenhill/librdkafka/issues/2672
[edenhill/librdkafka#3249]: https://github.com/edenhill/librdkafka/issues/3249
[non-exhaustive]: https://doc.rust-lang.org/reference/attributes/type_system.html#the-non_exhaustive-attribute
