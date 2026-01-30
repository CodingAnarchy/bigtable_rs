//!
//! A simple Google Bigtable client.
//!
//! See [`bigtable`] package for more info.
//!
//! [[github repo]]
//!
//! [`bigtable`]: mod@crate::bigtable
//! [github repo]: https://github.com/liufuyang/bigtable_rs
mod auth_service;
pub mod bigtable;
pub mod google;
mod root_ca_certificate;
mod streaming;
pub mod util;

// Re-export key types at crate root for convenience
pub use bigtable::{Error, Response, RpcStatus, TransportError};
pub use streaming::ResponseStream;

#[cfg(test)]
mod tests {
    #[test]
    fn it_works() {
        assert_eq!(2 + 2, 4);
    }
}
