//! Streaming response wrapper to isolate tonic types from the public API.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};
use tonic::codec::Streaming;

use crate::bigtable::Error;

/// A wrapper around streaming responses that hides the underlying tonic types.
///
/// This type implements [`Stream`] and provides convenient methods for consuming
/// streaming responses from Bigtable operations like `sample_row_keys()`,
/// `mutate_rows()`, and `execute_query()`.
///
/// # Example
///
/// ```rust,no_run
/// use bigtable_rs::bigtable::BigTableConnection;
/// use bigtable_rs::google::bigtable::v2::SampleRowKeysRequest;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let connection = BigTableConnection::new("project", "instance", true, 1, None).await?;
/// let mut client = connection.client();
///
/// let request = SampleRowKeysRequest {
///     table_name: client.get_full_table_name("my-table"),
///     ..Default::default()
/// };
///
/// let mut stream = client.sample_row_keys(request).await?;
///
/// // Collect all responses
/// let responses = stream.collect().await?;
///
/// // Or iterate using the Stream trait
/// // while let Some(result) = stream.next().await {
/// //     let response = result?;
/// //     // process response
/// // }
/// # Ok(())
/// # }
/// ```
pub struct ResponseStream<T> {
    inner: Pin<Box<dyn Stream<Item = Result<T, Error>> + Send>>,
}

impl<T> ResponseStream<T>
where
    T: 'static,
{
    /// Creates a new `ResponseStream` from a tonic `Streaming` response.
    pub(crate) fn from_tonic(stream: Streaming<T>) -> Self
    where
        T: Send,
    {
        let mapped = stream.map(|result| result.map_err(Error::from));
        ResponseStream {
            inner: Box::pin(mapped),
        }
    }

    /// Creates a new `ResponseStream` from any stream of `Result<T, Error>`.
    ///
    /// This is useful for testing and for wrapping other stream types.
    #[cfg(test)]
    pub(crate) fn from_stream<S>(stream: S) -> Self
    where
        S: Stream<Item = Result<T, Error>> + Send + 'static,
    {
        ResponseStream {
            inner: Box::pin(stream),
        }
    }

    /// Collects all items from the stream into a `Vec`.
    ///
    /// Returns an error if any item in the stream fails.
    pub async fn collect(self) -> Result<Vec<T>, Error> {
        let mut results = Vec::new();
        let mut stream = self;

        while let Some(result) = stream.next().await {
            results.push(result?);
        }

        Ok(results)
    }

    /// Returns the next item from the stream.
    ///
    /// Returns `None` when the stream is exhausted.
    pub async fn next(&mut self) -> Option<Result<T, Error>> {
        StreamExt::next(&mut self.inner).await
    }
}

impl<T> Stream for ResponseStream<T> {
    type Item = Result<T, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test]
    async fn test_response_stream_next_returns_items_in_order() {
        let items = vec![Ok(1), Ok(2), Ok(3)];
        let mut stream = ResponseStream::from_stream(stream::iter(items));

        assert_eq!(stream.next().await.unwrap().unwrap(), 1);
        assert_eq!(stream.next().await.unwrap().unwrap(), 2);
        assert_eq!(stream.next().await.unwrap().unwrap(), 3);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_response_stream_next_returns_none_when_empty() {
        let items: Vec<Result<i32, Error>> = vec![];
        let mut stream = ResponseStream::from_stream(stream::iter(items));

        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_response_stream_next_propagates_errors() {
        let items: Vec<Result<i32, Error>> = vec![
            Ok(1),
            Err(Error::RowNotFound),
            Ok(3), // This should still be reachable
        ];
        let mut stream = ResponseStream::from_stream(stream::iter(items));

        assert_eq!(stream.next().await.unwrap().unwrap(), 1);

        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, Error::RowNotFound));

        assert_eq!(stream.next().await.unwrap().unwrap(), 3);
    }

    #[tokio::test]
    async fn test_response_stream_collect_success() {
        let items = vec![Ok(1), Ok(2), Ok(3)];
        let stream = ResponseStream::from_stream(stream::iter(items));

        let collected = stream.collect().await.unwrap();
        assert_eq!(collected, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_response_stream_collect_empty() {
        let items: Vec<Result<i32, Error>> = vec![];
        let stream = ResponseStream::from_stream(stream::iter(items));

        let collected = stream.collect().await.unwrap();
        assert!(collected.is_empty());
    }

    #[tokio::test]
    async fn test_response_stream_collect_stops_on_error() {
        let items: Vec<Result<i32, Error>> = vec![Ok(1), Ok(2), Err(Error::RowNotFound), Ok(4)];
        let stream = ResponseStream::from_stream(stream::iter(items));

        let result = stream.collect().await;
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::RowNotFound));
    }

    #[tokio::test]
    async fn test_response_stream_implements_stream_trait() {
        use futures_util::TryStreamExt;

        let items = vec![Ok(10), Ok(20), Ok(30)];
        let stream = ResponseStream::from_stream(stream::iter(items));

        // Use TryStreamExt methods to verify Stream trait implementation
        let collected: Vec<i32> = stream.try_collect().await.unwrap();
        assert_eq!(collected, vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_response_stream_can_be_used_with_stream_combinators() {
        use futures_util::TryStreamExt;

        let items = vec![Ok(1), Ok(2), Ok(3), Ok(4), Ok(5)];
        let stream = ResponseStream::from_stream(stream::iter(items));

        // Use take to limit the stream
        let collected: Vec<i32> = stream.take(3).try_collect().await.unwrap();
        assert_eq!(collected, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_response_stream_with_string_items() {
        let items = vec![Ok("hello".to_string()), Ok("world".to_string())];
        let stream = ResponseStream::from_stream(stream::iter(items));

        let collected = stream.collect().await.unwrap();
        assert_eq!(collected, vec!["hello", "world"]);
    }

    #[tokio::test]
    async fn test_response_stream_with_complex_items() {
        #[derive(Debug, PartialEq)]
        struct TestItem {
            id: u32,
            name: String,
        }

        let items = vec![
            Ok(TestItem {
                id: 1,
                name: "first".to_string(),
            }),
            Ok(TestItem {
                id: 2,
                name: "second".to_string(),
            }),
        ];
        let stream = ResponseStream::from_stream(stream::iter(items));

        let collected = stream.collect().await.unwrap();
        assert_eq!(collected.len(), 2);
        assert_eq!(collected[0].id, 1);
        assert_eq!(collected[1].name, "second");
    }
}
