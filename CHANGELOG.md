# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- New `tonic-types` feature flag that exposes raw tonic client access methods for users who need direct access to the underlying `BigtableClient`. Note that enabling this feature may cause version conflicts if your crate uses a different tonic version.
- `RpcStatus` type: A library-owned representation of gRPC status codes and error details that doesn't expose tonic types in the public API.
- `TransportError` type: A library-owned representation of transport-level errors.
- `Response<T>` type: A wrapper around unary gRPC responses that hides the underlying tonic types.
- `ResponseStream<T>` type: A wrapper around streaming responses with convenient methods like `collect()` and `next()`.
- Re-exported key types (`Error`, `Response`, `RpcStatus`, `TransportError`, `ResponseStream`) at crate root for convenience.
- `From<RpcStatus> for tonic::Status` conversion (behind `tonic-types` feature).
- `From<Error> for tonic::Status` conversion (behind `tonic-types` feature) for easy error propagation to tonic-based gRPC servers.

### Changed

- `Error::TransportError` now wraps `TransportError` instead of `tonic::transport::Error`.
- `Error::RpcError` now wraps `RpcStatus` instead of `tonic::Status`.
- `Error::MetadataError` now contains a `String` message instead of `tonic::metadata::errors::InvalidMetadataValue`.
- Streaming methods (`sample_row_keys`, `mutate_rows`, `execute_query`) now return `ResponseStream<T>` instead of `tonic::codec::Streaming<T>`.

### Fixed

- Improved error messages for `MetadataError` variant.
