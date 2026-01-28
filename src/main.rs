use eventsource_stream::{Event, EventStream};
use futures::{Stream, TryStreamExt};
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

#[tokio::main]
async fn main() {

    const DATA_SIZE: usize = 8 * 1024 * 1024; // 8 MB
    const CHUNK_SIZE: usize = 1024; // 1 KB chunks

    // Build the expected data: 8MB of 'x' characters
    let expected_data: String = "x".repeat(DATA_SIZE);

    // Build the SSE message: "data: " + data + "\n\n"
    let full_message = format!("data: {}\n\n", expected_data);

    // Create a stream that yields small chunks
    struct SlowChunkStream {
        chunks: VecDeque<String>,
        pending_count: usize,
    }

    impl Stream for SlowChunkStream {
        type Item = Result<String, ()>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            // Alternate between Pending and Ready to simulate slow delivery
            if self.pending_count > 0 {
                self.pending_count -= 1;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }

            if let Some(chunk) = self.chunks.pop_front() {
                // Every other chunk, return Pending first
                self.pending_count = 1;
                Poll::Ready(Some(Ok(chunk)))
            } else {
                Poll::Ready(None)
            }
        }
    }

    // Split the message into small chunks
    let chunks: VecDeque<String> = full_message
        .as_bytes()
        .chunks(CHUNK_SIZE)
        .map(|c| String::from_utf8(c.to_vec()).unwrap())
        .collect();

    let stream = SlowChunkStream {
        chunks,
        pending_count: 0,
    };

    let events: Vec<Event> = EventStream::new(stream).try_collect().await.unwrap();

    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, "message");
    assert_eq!(events[0].data.len(), DATA_SIZE);
    assert_eq!(events[0].data, expected_data);
}
