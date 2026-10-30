use super::receive_time::ReceiveClock;
use super::segments::Segments;
use std::any::Any;

/// Parser state for one instrument in a continuous replay. The instrument (and
/// therefore the concrete state type) never changes during the stream's life.
#[derive(Default)]
pub(crate) struct ReplayContinuation {
    pub initialized: bool,
    book: Option<Box<dyn Any + Send>>,
    /// The segments the current window overlaps, decoded once for every
    /// window that reads them.
    segments: Segments,
    /// An on-chain feed's receive clock. See [`super::receive_time`].
    pub receive_clock: ReceiveClock,
}

impl ReplayContinuation {
    pub fn book<T: Default + Send + 'static>(&mut self) -> &mut T {
        self.book
            .get_or_insert_with(|| Box::<T>::default())
            .downcast_mut()
            .expect("one parser state type per replay instrument")
    }

    pub fn segments(&mut self) -> &mut Segments {
        &mut self.segments
    }

    /// The parser state and the kept segments together, for a reader that
    /// reads segments while it holds its state.
    pub fn book_and_segments<T: Default + Send + 'static>(&mut self) -> (&mut T, &mut Segments) {
        let book = self
            .book
            .get_or_insert_with(|| Box::<T>::default())
            .downcast_mut()
            .expect("one parser state type per replay instrument");
        (book, &mut self.segments)
    }
}
