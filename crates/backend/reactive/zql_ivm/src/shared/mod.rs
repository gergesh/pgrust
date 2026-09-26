//! Helpers shared with the CVR layer, inlined from the upstream `rust-cvr`
//! crate so that `zql_ivm` does not depend on it (rust-cvr pulls in a
//! Postgres client, tokio and OpenTelemetry). Each item is a verbatim or
//! reduced copy of its `rust-cvr` counterpart; see this crate's README.md.

pub mod row_signature;
pub mod string_compare;
