//! `bigtable` module provides a few convenient structs for calling Google Bigtable from Rust code.
//!
//!
//! Example usage:
//! ```rust,no_run
//! use bigtable_rs::bigtable;
//! use bigtable_rs::google::bigtable::v2::row_filter::{Chain, Filter};
//! use bigtable_rs::google::bigtable::v2::row_range::{EndKey, StartKey};
//! use bigtable_rs::google::bigtable::v2::{ReadRowsRequest, RowFilter, RowRange, RowSet};
//! use env_logger;
//! use std::error::Error;
//! use std::time::Duration;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn Error>> {
//!     env_logger::init();
//!
//!     let project_id = "project-1";
//!     let instance_name = "instance-1";
//!     let table_name = "table-1";
//!     let channel_size = 4;
//!     let timeout = Duration::from_secs(10);
//!
//!     let key_start: String = "key1".to_owned();
//!     let key_end: String = "key4".to_owned();
//!
//!     // make a bigtable client
//!     let connection = bigtable::BigTableConnection::new(
//!         project_id,
//!         instance_name,
//!         true,
//!         channel_size,
//!         Some(timeout),
//!     )
//!         .await?;
//!     let mut bigtable = connection.client();
//!
//!     // prepare a ReadRowsRequest
//!     let request = ReadRowsRequest {
//!         app_profile_id: "default".to_owned(),
//!         table_name: bigtable.get_full_table_name(table_name),
//!         rows_limit: 10,
//!         rows: Some(RowSet {
//!             row_keys: vec![], // use this field to put keys for reading specific rows
//!             row_ranges: vec![RowRange {
//!                 start_key: Some(StartKey::StartKeyClosed(key_start.into_bytes())),
//!                 end_key: Some(EndKey::EndKeyOpen(key_end.into_bytes())),
//!             }],
//!         }),
//!         filter: Some(RowFilter {
//!             filter: Some(Filter::Chain(Chain {
//!                 filters: vec![
//!                     RowFilter {
//!                         filter: Some(Filter::FamilyNameRegexFilter("cf1".to_owned())),
//!                     },
//!                     RowFilter {
//!                         filter: Some(Filter::ColumnQualifierRegexFilter("c1".as_bytes().to_vec())),
//!                     },
//!                     RowFilter {
//!                         filter: Some(Filter::CellsPerColumnLimitFilter(1)),
//!                     },
//!                 ],
//!             })),
//!         }),
//!         ..ReadRowsRequest::default()
//!     };
//!
//!     // calling bigtable API to get results
//!     let response = bigtable.read_rows(request).await?;
//!
//!     // simply print results for example usage
//!     response.into_iter().for_each(|(key, data)| {
//!         println!("------------\n{}", String::from_utf8(key.clone()).unwrap());
//!         data.into_iter().for_each(|row_cell| {
//!             println!(
//!                 "    [{}:{}] \"{}\" @ {}",
//!                 row_cell.family_name,
//!                 String::from_utf8(row_cell.qualifier).unwrap(),
//!                 String::from_utf8(row_cell.value).unwrap(),
//!                 row_cell.timestamp_micros
//!             )
//!         })
//!     });
//!
//!     Ok(())
//! }
//! ```

use std::ops::Deref;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::Stream;
use gcp_auth::TokenProvider;
use log::info;
use thiserror::Error;
use tokio::net::UnixStream;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;
use tonic::IntoRequest;
use tonic::{transport::Channel, transport::ClientTlsConfig};
use tower::ServiceBuilder;

use crate::auth_service::AuthSvc;
use crate::bigtable::read_rows::{decode_read_rows_response, decode_read_rows_response_stream};
use crate::google::bigtable::v2::{
    bigtable_client::BigtableClient, MutateRowRequest, MutateRowResponse, MutateRowsRequest,
    MutateRowsResponse, PingAndWarmRequest, PingAndWarmResponse, ReadModifyWriteRowRequest,
    ReadModifyWriteRowResponse, ReadRowsRequest, RowSet, SampleRowKeysRequest,
    SampleRowKeysResponse,
};
use crate::google::bigtable::v2::{
    CheckAndMutateRowRequest, CheckAndMutateRowResponse, ExecuteQueryRequest, ExecuteQueryResponse,
};
use crate::streaming::ResponseStream;
use crate::{root_ca_certificate, util::get_row_range_from_prefix};

pub mod read_rows;

/// An alias for Vec<u8> as row key
type RowKey = Vec<u8>;
/// A convenient Result type
type Result<T> = std::result::Result<T, Error>;

/// A data structure for returning the read content of a cell in a row.
#[derive(Debug)]
pub struct RowCell {
    pub family_name: String,
    pub qualifier: Vec<u8>,
    pub value: Vec<u8>,
    pub timestamp_micros: i64,
    pub labels: Vec<String>,
}

/// A library-owned representation of gRPC status codes and error details.
///
/// This type wraps the information from a gRPC status without exposing tonic types
/// in the public API.
#[derive(Debug, Clone)]
pub struct RpcStatus {
    /// The gRPC status code.
    pub code: i32,
    /// The error message.
    pub message: String,
    /// Raw details bytes from the gRPC status.
    pub details: Vec<u8>,
}

impl RpcStatus {
    /// gRPC status code for OK (0).
    pub const OK: i32 = 0;
    /// gRPC status code for CANCELLED (1).
    pub const CANCELLED: i32 = 1;
    /// gRPC status code for UNKNOWN (2).
    pub const UNKNOWN: i32 = 2;
    /// gRPC status code for INVALID_ARGUMENT (3).
    pub const INVALID_ARGUMENT: i32 = 3;
    /// gRPC status code for DEADLINE_EXCEEDED (4).
    pub const DEADLINE_EXCEEDED: i32 = 4;
    /// gRPC status code for NOT_FOUND (5).
    pub const NOT_FOUND: i32 = 5;
    /// gRPC status code for ALREADY_EXISTS (6).
    pub const ALREADY_EXISTS: i32 = 6;
    /// gRPC status code for PERMISSION_DENIED (7).
    pub const PERMISSION_DENIED: i32 = 7;
    /// gRPC status code for RESOURCE_EXHAUSTED (8).
    pub const RESOURCE_EXHAUSTED: i32 = 8;
    /// gRPC status code for FAILED_PRECONDITION (9).
    pub const FAILED_PRECONDITION: i32 = 9;
    /// gRPC status code for ABORTED (10).
    pub const ABORTED: i32 = 10;
    /// gRPC status code for OUT_OF_RANGE (11).
    pub const OUT_OF_RANGE: i32 = 11;
    /// gRPC status code for UNIMPLEMENTED (12).
    pub const UNIMPLEMENTED: i32 = 12;
    /// gRPC status code for INTERNAL (13).
    pub const INTERNAL: i32 = 13;
    /// gRPC status code for UNAVAILABLE (14).
    pub const UNAVAILABLE: i32 = 14;
    /// gRPC status code for DATA_LOSS (15).
    pub const DATA_LOSS: i32 = 15;
    /// gRPC status code for UNAUTHENTICATED (16).
    pub const UNAUTHENTICATED: i32 = 16;

    /// Returns true if the status code indicates success (OK).
    pub fn is_ok(&self) -> bool {
        self.code == Self::OK
    }
}

impl std::fmt::Display for RpcStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "gRPC status {}: {}", self.code, self.message)
    }
}

impl From<tonic::Status> for RpcStatus {
    fn from(status: tonic::Status) -> Self {
        RpcStatus {
            code: status.code() as i32,
            message: status.message().to_string(),
            details: status.details().to_vec(),
        }
    }
}

/// Convert `RpcStatus` back to `tonic::Status`.
///
/// This is useful when you need to propagate errors to your own tonic-based
/// gRPC server or when interoperating with other tonic-based code.
///
/// Note: The details field is preserved but may not be identical to the original
/// tonic::Status details due to serialization.
#[cfg(feature = "tonic-types")]
impl From<RpcStatus> for tonic::Status {
    fn from(status: RpcStatus) -> Self {
        let code = match status.code {
            0 => tonic::Code::Ok,
            1 => tonic::Code::Cancelled,
            2 => tonic::Code::Unknown,
            3 => tonic::Code::InvalidArgument,
            4 => tonic::Code::DeadlineExceeded,
            5 => tonic::Code::NotFound,
            6 => tonic::Code::AlreadyExists,
            7 => tonic::Code::PermissionDenied,
            8 => tonic::Code::ResourceExhausted,
            9 => tonic::Code::FailedPrecondition,
            10 => tonic::Code::Aborted,
            11 => tonic::Code::OutOfRange,
            12 => tonic::Code::Unimplemented,
            13 => tonic::Code::Internal,
            14 => tonic::Code::Unavailable,
            15 => tonic::Code::DataLoss,
            16 => tonic::Code::Unauthenticated,
            _ => tonic::Code::Unknown,
        };

        if status.details.is_empty() {
            tonic::Status::new(code, status.message)
        } else {
            tonic::Status::with_details(code, status.message, status.details.into())
        }
    }
}

/// A library-owned representation of transport errors.
///
/// This type wraps transport-level errors without exposing tonic types
/// in the public API.
#[derive(Debug)]
pub struct TransportError {
    /// The error message describing the transport failure.
    pub message: String,
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for TransportError {}

impl From<tonic::transport::Error> for TransportError {
    fn from(err: tonic::transport::Error) -> Self {
        TransportError {
            message: err.to_string(),
        }
    }
}

/// Error types the client may have.
#[derive(Debug, Error)]
pub enum Error {
    #[error("AccessToken error: {0}")]
    AccessTokenError(String),

    #[error("Certificate error: {0}")]
    CertificateError(String),

    #[error("I/O Error: {0}")]
    IoError(std::io::Error),

    #[error("Transport error: {0}")]
    TransportError(TransportError),

    #[error("Chunk error")]
    ChunkError(String),

    #[error("Row not found")]
    RowNotFound,

    #[error("Row write failed")]
    RowWriteFailed,

    #[error("Object not found: {0}")]
    ObjectNotFound(String),

    #[error("Object is corrupt: {0}")]
    ObjectCorrupt(String),

    #[error("RPC error: {0}")]
    RpcError(RpcStatus),

    #[error("Timeout error after {0} seconds")]
    TimeoutError(u64),

    #[error("GCPAuthError error: {0}")]
    GCPAuthError(#[from] gcp_auth::Error),

    #[error("Invalid metadata: {0}")]
    MetadataError(String),
}

impl std::convert::From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Self::IoError(err)
    }
}

impl std::convert::From<tonic::transport::Error> for Error {
    fn from(err: tonic::transport::Error) -> Self {
        Self::TransportError(TransportError::from(err))
    }
}

impl std::convert::From<tonic::Status> for Error {
    fn from(err: tonic::Status) -> Self {
        Self::RpcError(RpcStatus::from(err))
    }
}

/// Convert `Error` to `tonic::Status`.
///
/// This is useful when you need to propagate bigtable_rs errors to your own
/// tonic-based gRPC server.
///
/// Conversion rules:
/// - `RpcError` preserves the original gRPC status code
/// - `RowNotFound` and `ObjectNotFound` map to `NOT_FOUND`
/// - `TimeoutError` maps to `DEADLINE_EXCEEDED`
/// - `AccessTokenError` and `GCPAuthError` map to `UNAUTHENTICATED`
/// - Other errors map to `INTERNAL`
#[cfg(feature = "tonic-types")]
impl From<Error> for tonic::Status {
    fn from(err: Error) -> Self {
        match err {
            Error::RpcError(status) => tonic::Status::from(status),
            Error::RowNotFound => tonic::Status::not_found("Row not found"),
            Error::ObjectNotFound(msg) => tonic::Status::not_found(msg),
            Error::TimeoutError(secs) => {
                tonic::Status::deadline_exceeded(format!("Timeout after {} seconds", secs))
            }
            Error::AccessTokenError(msg) => tonic::Status::unauthenticated(msg),
            Error::GCPAuthError(err) => tonic::Status::unauthenticated(err.to_string()),
            Error::TransportError(err) => tonic::Status::unavailable(err.message),
            Error::IoError(err) => tonic::Status::internal(err.to_string()),
            Error::CertificateError(msg) => tonic::Status::internal(msg),
            Error::ChunkError(msg) => tonic::Status::data_loss(msg),
            Error::RowWriteFailed => tonic::Status::aborted("Row write failed"),
            Error::ObjectCorrupt(msg) => tonic::Status::data_loss(msg),
            Error::MetadataError(msg) => tonic::Status::invalid_argument(msg),
        }
    }
}

/// A wrapper around unary gRPC responses that hides the underlying tonic types.
///
/// This type provides access to the response data without exposing tonic's
/// `Response` type in the public API.
#[derive(Debug)]
pub struct Response<T> {
    inner: T,
}

impl<T> Response<T> {
    /// Creates a new `Response` from a tonic `Response`.
    pub(crate) fn from_tonic(response: tonic::Response<T>) -> Self {
        Response {
            inner: response.into_inner(),
        }
    }

    /// Consumes the response and returns the inner value.
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Returns a reference to the inner value.
    pub fn get_ref(&self) -> &T {
        &self.inner
    }
}

impl<T> Deref for Response<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// For initiate a Bigtable connection, then a `Bigtable` client can be made from it.
#[derive(Clone)]
pub struct BigTableConnection {
    client: BigtableClient<AuthSvc>,
    table_prefix: Arc<String>,
    instance_prefix: Arc<String>,
    timeout: Arc<Option<Duration>>,
}

impl BigTableConnection {
    /// Establish a connection to the BigTable instance named `instance_name`.  If read-only access
    /// is required, the `read_only` flag should be used to reduce the requested OAuth2 scope.
    ///
    /// The GOOGLE_APPLICATION_CREDENTIALS environment variable will be used to determine the
    /// program name that contains the BigTable instance in addition to access credentials.
    ///
    /// The BIGTABLE_EMULATOR_HOST environment variable is also respected.
    ///
    /// `channel_size` defines the number of connections (or channels) established to Bigtable
    /// service, and the requests are load balanced onto all the channels. You must therefore
    /// make sure all of these connections are open when a new request is to be sent.
    /// Idle connections are automatically closed in "a few minutes". Therefore it is important to
    /// make sure you have a high enough QPS to send at least one request through all the
    /// connections (in every service host) every minute. If not, you should consider decreasing the
    /// channel size. If you are not sure what value to pick and your load is low, just start with 1.
    /// The recommended value could be 2 x the thread count in your tokio environment see info here
    /// https://docs.rs/tokio/latest/tokio/attr.main.html, but it might be a very different case for
    /// different applications.
    ///
    pub async fn new(
        project_id: &str,
        instance_name: &str,
        is_read_only: bool,
        channel_size: usize,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        match std::env::var("BIGTABLE_EMULATOR_HOST") {
            Ok(endpoint) => Self::new_with_emulator(
                endpoint.as_str(),
                project_id,
                instance_name,
                is_read_only,
                timeout,
            ),

            Err(_) => {
                let token_provider = gcp_auth::provider().await?;
                Self::new_with_token_provider(
                    project_id,
                    instance_name,
                    is_read_only,
                    channel_size,
                    timeout,
                    token_provider,
                )
            }
        }
    }
    /// Establish a connection to the BigTable instance named `instance_name`.  If read-only access
    /// is required, the `read_only` flag should be used to reduce the requested OAuth2 scope.
    ///
    /// The `authentication_manager` variable will be used to determine the
    /// program name that contains the BigTable instance in addition to access credentials.
    ///
    ///
    /// `channel_size` defines the number of connections (or channels) established to Bigtable
    /// service, and the requests are load balanced onto all the channels. You must therefore
    /// make sure all of these connections are open when a new request is to be sent.
    /// Idle connections are automatically closed in "a few minutes". Therefore it is important to
    /// make sure you have a high enough QPS to send at least one request through all the
    /// connections (in every service host) every minute. If not, you should consider decreasing the
    /// channel size. If you are not sure what value to pick and your load is low, just start with 1.
    /// The recommended value could be 2 x the thread count in your tokio environment see info here
    /// https://docs.rs/tokio/latest/tokio/attr.main.html, but it might be a very different case for
    /// different applications.
    ///
    pub fn new_with_token_provider(
        project_id: &str,
        instance_name: &str,
        is_read_only: bool,
        channel_size: usize,
        timeout: Option<Duration>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Result<Self> {
        match std::env::var("BIGTABLE_EMULATOR_HOST") {
            Ok(endpoint) => Self::new_with_emulator(
                endpoint.as_str(),
                project_id,
                instance_name,
                is_read_only,
                timeout,
            ),

            Err(_) => {
                let instance_prefix = format!("projects/{project_id}/instances/{instance_name}");
                let table_prefix = format!("{instance_prefix}/tables/");

                let endpoints: Result<Vec<Endpoint>> = vec![0; channel_size.max(1)]
                    .iter()
                    .map(move |_| {
                        Channel::from_static("https://bigtable.googleapis.com")
                            .tls_config(
                                ClientTlsConfig::new()
                                    .ca_certificate(
                                        root_ca_certificate::load()
                                            .map_err(Error::CertificateError)
                                            .expect("root certificate error"),
                                    )
                                    .domain_name("bigtable.googleapis.com"),
                            )
                            .map_err(|e| Error::TransportError(TransportError::from(e)))
                    })
                    .collect();

                let endpoints: Vec<Endpoint> = endpoints?
                    .into_iter()
                    .map(|ep| {
                        ep.http2_keep_alive_interval(Duration::from_secs(60))
                            .keep_alive_while_idle(true)
                    })
                    .map(|ep| {
                        if let Some(timeout) = timeout {
                            ep.timeout(timeout)
                        } else {
                            ep
                        }
                    })
                    .collect();

                // construct a channel, by balancing over all endpoints.
                let channel = Channel::balance_list(endpoints.into_iter());

                let token_provider = Some(token_provider);
                Ok(Self {
                    client: create_client(channel, token_provider, is_read_only),
                    table_prefix: Arc::new(table_prefix),
                    instance_prefix: Arc::new(instance_prefix),
                    timeout: Arc::new(timeout),
                })
            }
        }
    }

    /// Establish a connection to a BigTable emulator at [emulator_endpoint].
    /// This is usually covered by [Self::new] or [Self::new_with_auth_manager],
    /// which both support the `BIGTABLE_EMULATOR_HOST` env variable. However,
    /// this function can also be used directly, in case setting
    /// `BIGTABLE_EMULATOR_HOST` is inconvenient.
    pub fn new_with_emulator(
        emulator_endpoint: &str,
        project_id: &str,
        instance_name: &str,
        is_read_only: bool,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        info!("Connecting to bigtable emulator at {}", emulator_endpoint);

        // configures the endpoint with the specified parameters
        fn configure_endpoint(endpoint: Endpoint, timeout: Option<Duration>) -> Endpoint {
            let endpoint = endpoint
                .http2_keep_alive_interval(Duration::from_secs(60))
                .keep_alive_while_idle(true);

            if let Some(timeout) = timeout {
                endpoint.timeout(timeout)
            } else {
                endpoint
            }
        }

        // Parse emulator_endpoint. Officially, it's only host:port,
        // but unix:///path/to/unix.sock also works in the Go SDK at least.
        // Having the emulator listen on unix domain sockets without ip2unix is
        // covered in https://github.com/googleapis/google-cloud-go/pull/9665.
        let channel = if let Some(path) = emulator_endpoint.strip_prefix("unix://") {
            // the URL doesn't matter, we use a custom connector.
            let endpoint = Endpoint::from_static("http://[::]:50051");
            let endpoint = configure_endpoint(endpoint, timeout);

            let path: String = path.to_string();
            let connector = tower::service_fn({
                move |_: tonic::transport::Uri| {
                    let path = path.clone();
                    async move {
                        let stream = UnixStream::connect(path).await?;
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                    }
                }
            });

            endpoint.connect_with_connector_lazy(connector)
        } else {
            let endpoint = Channel::from_shared(format!("http://{}", emulator_endpoint))
                .expect("invalid connection emulator uri");
            let endpoint = configure_endpoint(endpoint, timeout);

            endpoint.connect_lazy()
        };

        Ok(Self {
            client: create_client(channel, None, is_read_only),
            table_prefix: Arc::new(format!(
                "projects/{}/instances/{}/tables/",
                project_id, instance_name
            )),
            instance_prefix: Arc::new(format!(
                "projects/{}/instances/{}",
                project_id, instance_name
            )),
            timeout: Arc::new(timeout),
        })
    }

    /// Create a new BigTable client by cloning needed properties.
    ///
    /// Clients require `&mut self`, due to `Tonic::transport::Channel` limitations, however
    /// the created new clients can be cheaply cloned and thus can be send to different threads
    pub fn client(&self) -> BigTable {
        BigTable {
            client: self.client.clone(),
            instance_prefix: self.instance_prefix.clone(),
            table_prefix: self.table_prefix.clone(),
            timeout: self.timeout.clone(),
        }
    }

    /// Configure the inner BigtableClient on the connection.
    ///
    /// **Warning:** Using this method exposes tonic types and may cause version
    /// conflicts if your crate uses a different tonic version.
    ///
    /// This method is only available when the `tonic-types` feature is enabled.
    #[cfg(feature = "tonic-types")]
    pub fn configure_inner_client(
        &mut self,
        config_fn: fn(BigtableClient<AuthSvc>) -> BigtableClient<AuthSvc>,
    ) {
        self.client = config_fn(self.client.clone());
    }
}

/// Helper function to create a BigtableClient<AuthSvc>
/// from a channel.
fn create_client(
    channel: Channel,
    token_provider: Option<Arc<dyn TokenProvider>>,
    read_only: bool,
) -> BigtableClient<AuthSvc> {
    let scopes = if read_only {
        "https://www.googleapis.com/auth/bigtable.data.readonly"
    } else {
        "https://www.googleapis.com/auth/bigtable.data"
    };

    let auth_svc = ServiceBuilder::new()
        .layer_fn(|c| AuthSvc::new(c, token_provider.clone(), scopes.to_string()))
        .service(channel);
    BigtableClient::new(auth_svc)
}

/// The core struct for Bigtable client, which wraps a gPRC client defined by Bigtable proto.
/// In order to easily use this struct in multiple threads, we only store cloneable references here.
/// `BigtableClient<AuthSvc>` is a type alias of `BigtableClient` and it wraps a tonic Channel.
/// Cloning on `Bigtable` is cheap.
///
/// Bigtable can be created via `bigtable::BigTableConnection::new()` and cloned
/// ```rust,no_run
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///   use bigtable_rs::bigtable;
///   let connection = bigtable::BigTableConnection::new("p-id", "i-id", true, 1, None).await?;
///   let bt_client = connection.client();
///   // Cheap to clone clients and used in other places.
///   let bt_client2 = bt_client.clone();
///   Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct BigTable {
    // clone is cheap with Channel, see https://docs.rs/tonic/latest/tonic/transport/struct.Channel.html
    client: BigtableClient<AuthSvc>,
    instance_prefix: Arc<String>,
    table_prefix: Arc<String>,
    timeout: Arc<Option<Duration>>,
}

impl BigTable {
    /// Wrapped `check_and_mutate_row` method
    pub async fn check_and_mutate_row(
        &mut self,
        request: CheckAndMutateRowRequest,
    ) -> Result<CheckAndMutateRowResponse> {
        let response = self
            .client
            .check_and_mutate_row(request)
            .await?
            .into_inner();
        Ok(response)
    }

    /// Wrapped `read_rows` method
    pub async fn read_rows(
        &mut self,
        request: ReadRowsRequest,
    ) -> Result<Vec<(RowKey, Vec<RowCell>)>> {
        let response = self.client.read_rows(request).await?.into_inner();
        decode_read_rows_response(self.timeout.as_ref(), response).await
    }

    /// Provide `read_rows_with_prefix` method to allow using a prefix as key
    pub async fn read_rows_with_prefix(
        &mut self,
        mut request: ReadRowsRequest,
        prefix: Vec<u8>,
    ) -> Result<Vec<(RowKey, Vec<RowCell>)>> {
        let row_range = get_row_range_from_prefix(prefix);
        request.rows = Some(RowSet {
            row_keys: vec![], // use this field to put keys for reading specific rows
            row_ranges: vec![row_range],
        });
        let response = self.client.read_rows(request).await?.into_inner();
        decode_read_rows_response(self.timeout.as_ref(), response).await
    }

    /// Streaming support for `read_rows` method
    pub async fn stream_rows(
        &mut self,
        request: ReadRowsRequest,
    ) -> Result<impl Stream<Item = Result<(RowKey, Vec<RowCell>)>>> {
        let response = self.client.read_rows(request).await?.into_inner();
        let stream = decode_read_rows_response_stream(response).await;
        Ok(stream)
    }

    /// Streaming support for `read_rows_with_prefix` method
    pub async fn stream_rows_with_prefix(
        &mut self,
        mut request: ReadRowsRequest,
        prefix: Vec<u8>,
    ) -> Result<impl Stream<Item = Result<(RowKey, Vec<RowCell>)>>> {
        let row_range = get_row_range_from_prefix(prefix);
        request.rows = Some(RowSet {
            row_keys: vec![],
            row_ranges: vec![row_range],
        });
        let response = self.client.read_rows(request).await?.into_inner();
        let stream = decode_read_rows_response_stream(response).await;
        Ok(stream)
    }

    /// Wrapped `sample_row_keys` method.
    pub async fn sample_row_keys(
        &mut self,
        request: SampleRowKeysRequest,
    ) -> Result<ResponseStream<SampleRowKeysResponse>> {
        let response = self.client.sample_row_keys(request).await?.into_inner();
        Ok(ResponseStream::from_tonic(response))
    }

    /// Wrapped `mutate_row` method.
    pub async fn mutate_row(
        &mut self,
        request: MutateRowRequest,
    ) -> Result<Response<MutateRowResponse>> {
        let response = self.client.mutate_row(request).await?;
        Ok(Response::from_tonic(response))
    }

    /// Wrapped `mutate_rows` method.
    pub async fn mutate_rows(
        &mut self,
        request: MutateRowsRequest,
    ) -> Result<ResponseStream<MutateRowsResponse>> {
        let response = self.client.mutate_rows(request).await?.into_inner();
        Ok(ResponseStream::from_tonic(response))
    }

    /// Wrapped `execute_query` method.
    pub async fn execute_query(
        &mut self,
        request: ExecuteQueryRequest,
    ) -> Result<ResponseStream<ExecuteQueryResponse>> {
        let app_profile_id = request.app_profile_id.clone();
        let mut tonic_req: tonic::Request<_> = request.into_request();
        // Add x-goog-request-params header with routing options, without those the call fails.
        tonic_req.metadata_mut().insert(
            "x-goog-request-params",
            MetadataValue::from_str(&format!(
                "name={}&app_profile_id={}",
                self.instance_prefix, app_profile_id
            ))
            .map_err(|e| Error::MetadataError(e.to_string()))?,
        );
        let response = self.client.execute_query(tonic_req).await?.into_inner();
        Ok(ResponseStream::from_tonic(response))
    }

    /// Wrapped `ping_and_warm` method.
    ///
    /// Warms up the connection to the Bigtable service and verifies that the
    /// client can communicate with the server.
    pub async fn ping_and_warm(
        &mut self,
        request: PingAndWarmRequest,
    ) -> Result<Response<PingAndWarmResponse>> {
        let response = self.client.ping_and_warm(request).await?;
        Ok(Response::from_tonic(response))
    }

    /// Wrapped `read_modify_write_row` method.
    ///
    /// Modifies a row atomically on the server. The method reads the latest
    /// existing timestamp and value from the specified columns and writes a new
    /// entry based on pre-defined read/modify/write rules.
    pub async fn read_modify_write_row(
        &mut self,
        request: ReadModifyWriteRowRequest,
    ) -> Result<Response<ReadModifyWriteRowResponse>> {
        let response = self.client.read_modify_write_row(request).await?;
        Ok(Response::from_tonic(response))
    }

    /// Access the underlying tonic BigtableClient.
    ///
    /// **Warning:** Using this method exposes tonic types and may cause version
    /// conflicts if your crate uses a different tonic version.
    ///
    /// This method is only available when the `tonic-types` feature is enabled.
    #[cfg(feature = "tonic-types")]
    pub fn get_client(&mut self) -> &mut BigtableClient<AuthSvc> {
        &mut self.client
    }

    /// Configure the inner BigtableClient.
    ///
    /// **Warning:** Using this method exposes tonic types and may cause version
    /// conflicts if your crate uses a different tonic version.
    ///
    /// This method is only available when the `tonic-types` feature is enabled.
    #[cfg(feature = "tonic-types")]
    pub fn configure_inner_client(
        &mut self,
        config_fn: fn(BigtableClient<AuthSvc>) -> BigtableClient<AuthSvc>,
    ) {
        self.client = config_fn(self.client.clone());
    }

    /// Provide a convenient method to get full table, which can be used for building requests.
    pub fn get_full_table_name(&self, table_name: &str) -> String {
        [&self.table_prefix, table_name].concat()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod rpc_status_tests {
        use super::*;

        #[test]
        fn test_rpc_status_constants() {
            assert_eq!(RpcStatus::OK, 0);
            assert_eq!(RpcStatus::CANCELLED, 1);
            assert_eq!(RpcStatus::UNKNOWN, 2);
            assert_eq!(RpcStatus::INVALID_ARGUMENT, 3);
            assert_eq!(RpcStatus::DEADLINE_EXCEEDED, 4);
            assert_eq!(RpcStatus::NOT_FOUND, 5);
            assert_eq!(RpcStatus::ALREADY_EXISTS, 6);
            assert_eq!(RpcStatus::PERMISSION_DENIED, 7);
            assert_eq!(RpcStatus::RESOURCE_EXHAUSTED, 8);
            assert_eq!(RpcStatus::FAILED_PRECONDITION, 9);
            assert_eq!(RpcStatus::ABORTED, 10);
            assert_eq!(RpcStatus::OUT_OF_RANGE, 11);
            assert_eq!(RpcStatus::UNIMPLEMENTED, 12);
            assert_eq!(RpcStatus::INTERNAL, 13);
            assert_eq!(RpcStatus::UNAVAILABLE, 14);
            assert_eq!(RpcStatus::DATA_LOSS, 15);
            assert_eq!(RpcStatus::UNAUTHENTICATED, 16);
        }

        #[test]
        fn test_rpc_status_is_ok() {
            let ok_status = RpcStatus {
                code: RpcStatus::OK,
                message: "success".to_string(),
                details: vec![],
            };
            assert!(ok_status.is_ok());

            let error_status = RpcStatus {
                code: RpcStatus::NOT_FOUND,
                message: "not found".to_string(),
                details: vec![],
            };
            assert!(!error_status.is_ok());
        }

        #[test]
        fn test_rpc_status_display() {
            let status = RpcStatus {
                code: RpcStatus::NOT_FOUND,
                message: "resource not found".to_string(),
                details: vec![],
            };
            let display = format!("{}", status);
            assert!(display.contains("5"));
            assert!(display.contains("resource not found"));
        }

        #[test]
        fn test_rpc_status_from_tonic_status() {
            let tonic_status = tonic::Status::not_found("test resource not found");
            let rpc_status = RpcStatus::from(tonic_status);

            assert_eq!(rpc_status.code, RpcStatus::NOT_FOUND);
            assert_eq!(rpc_status.message, "test resource not found");
        }

        #[test]
        fn test_rpc_status_clone() {
            let status = RpcStatus {
                code: RpcStatus::INTERNAL,
                message: "internal error".to_string(),
                details: vec![1, 2, 3],
            };
            let cloned = status.clone();

            assert_eq!(cloned.code, status.code);
            assert_eq!(cloned.message, status.message);
            assert_eq!(cloned.details, status.details);
        }

        #[test]
        #[cfg(feature = "tonic-types")]
        fn test_rpc_status_to_tonic_status() {
            let rpc_status = RpcStatus {
                code: RpcStatus::NOT_FOUND,
                message: "resource not found".to_string(),
                details: vec![],
            };

            let tonic_status = tonic::Status::from(rpc_status);
            assert_eq!(tonic_status.code(), tonic::Code::NotFound);
            assert_eq!(tonic_status.message(), "resource not found");
        }

        #[test]
        #[cfg(feature = "tonic-types")]
        fn test_rpc_status_roundtrip() {
            // Create a tonic::Status, convert to RpcStatus, then back to tonic::Status
            let original = tonic::Status::permission_denied("access denied");
            let rpc_status = RpcStatus::from(original);
            let converted = tonic::Status::from(rpc_status);

            assert_eq!(converted.code(), tonic::Code::PermissionDenied);
            assert_eq!(converted.message(), "access denied");
        }

        #[test]
        #[cfg(feature = "tonic-types")]
        fn test_rpc_status_to_tonic_with_details() {
            let details = vec![1, 2, 3, 4, 5];
            let rpc_status = RpcStatus {
                code: RpcStatus::INTERNAL,
                message: "internal error".to_string(),
                details: details.clone(),
            };

            let tonic_status = tonic::Status::from(rpc_status);
            assert_eq!(tonic_status.code(), tonic::Code::Internal);
            assert_eq!(tonic_status.details(), &details[..]);
        }

        #[test]
        #[cfg(feature = "tonic-types")]
        fn test_rpc_status_to_tonic_unknown_code() {
            let rpc_status = RpcStatus {
                code: 99, // Unknown code
                message: "unknown error".to_string(),
                details: vec![],
            };

            let tonic_status = tonic::Status::from(rpc_status);
            assert_eq!(tonic_status.code(), tonic::Code::Unknown);
        }
    }

    #[cfg(feature = "tonic-types")]
    mod error_to_tonic_tests {
        use super::*;

        #[test]
        fn test_error_rpc_error_to_tonic() {
            let error = Error::RpcError(RpcStatus {
                code: RpcStatus::NOT_FOUND,
                message: "not found".to_string(),
                details: vec![],
            });

            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::NotFound);
            assert_eq!(tonic_status.message(), "not found");
        }

        #[test]
        fn test_error_row_not_found_to_tonic() {
            let error = Error::RowNotFound;
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::NotFound);
        }

        #[test]
        fn test_error_object_not_found_to_tonic() {
            let error = Error::ObjectNotFound("object xyz".to_string());
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::NotFound);
            assert!(tonic_status.message().contains("object xyz"));
        }

        #[test]
        fn test_error_timeout_to_tonic() {
            let error = Error::TimeoutError(30);
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::DeadlineExceeded);
            assert!(tonic_status.message().contains("30"));
        }

        #[test]
        fn test_error_access_token_to_tonic() {
            let error = Error::AccessTokenError("invalid token".to_string());
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::Unauthenticated);
        }

        #[test]
        fn test_error_transport_to_tonic() {
            let error = Error::TransportError(TransportError {
                message: "connection failed".to_string(),
            });
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::Unavailable);
        }

        #[test]
        fn test_error_chunk_error_to_tonic() {
            let error = Error::ChunkError("invalid chunk".to_string());
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::DataLoss);
        }

        #[test]
        fn test_error_row_write_failed_to_tonic() {
            let error = Error::RowWriteFailed;
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::Aborted);
        }

        #[test]
        fn test_error_metadata_to_tonic() {
            let error = Error::MetadataError("bad header".to_string());
            let tonic_status = tonic::Status::from(error);
            assert_eq!(tonic_status.code(), tonic::Code::InvalidArgument);
        }
    }

    mod transport_error_tests {
        use super::*;

        #[test]
        fn test_transport_error_display() {
            let error = TransportError {
                message: "connection refused".to_string(),
            };
            let display = format!("{}", error);
            assert_eq!(display, "connection refused");
        }

        #[test]
        fn test_transport_error_debug() {
            let error = TransportError {
                message: "timeout".to_string(),
            };
            let debug = format!("{:?}", error);
            assert!(debug.contains("timeout"));
        }

        #[test]
        fn test_transport_error_is_std_error() {
            let error = TransportError {
                message: "test error".to_string(),
            };
            // Verify it implements std::error::Error by using it as a trait object
            let _: &dyn std::error::Error = &error;
        }
    }

    mod response_tests {
        use super::*;

        #[test]
        fn test_response_into_inner() {
            let response = Response { inner: 42 };
            assert_eq!(response.into_inner(), 42);
        }

        #[test]
        fn test_response_get_ref() {
            let response = Response {
                inner: "test".to_string(),
            };
            assert_eq!(response.get_ref(), "test");
        }

        #[test]
        fn test_response_deref() {
            let response = Response {
                inner: vec![1, 2, 3],
            };
            // Test Deref by calling Vec methods directly on Response
            assert_eq!(response.len(), 3);
            assert_eq!(response[0], 1);
        }

        #[test]
        fn test_response_debug() {
            let response = Response { inner: 123 };
            let debug = format!("{:?}", response);
            assert!(debug.contains("123"));
        }
    }

    mod error_conversion_tests {
        use super::*;

        #[test]
        fn test_error_from_io_error() {
            let io_error = std::io::Error::new(std::io::ErrorKind::NotFound, "file not found");
            let error = Error::from(io_error);

            match error {
                Error::IoError(e) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
                _ => panic!("Expected IoError variant"),
            }
        }

        #[test]
        fn test_error_from_tonic_status() {
            let tonic_status = tonic::Status::permission_denied("access denied");
            let error = Error::from(tonic_status);

            match error {
                Error::RpcError(status) => {
                    assert_eq!(status.code, RpcStatus::PERMISSION_DENIED);
                    assert_eq!(status.message, "access denied");
                }
                _ => panic!("Expected RpcError variant"),
            }
        }

        #[test]
        fn test_error_display() {
            let error = Error::RpcError(RpcStatus {
                code: RpcStatus::UNAVAILABLE,
                message: "service unavailable".to_string(),
                details: vec![],
            });
            let display = format!("{}", error);
            assert!(display.contains("RPC error"));
            assert!(display.contains("service unavailable"));
        }

        #[test]
        fn test_error_metadata_error() {
            let error = Error::MetadataError("invalid header value".to_string());
            let display = format!("{}", error);
            assert!(display.contains("invalid header value"));
        }
    }
}
