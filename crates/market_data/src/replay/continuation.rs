use std::any::Any;

/// Parser state for one instrument in a continuous replay. The instrument (and
/// therefore the concrete state type) never changes during the stream's life.
#[derive(Default)]
pub(crate) struct ReplayContinuation {
    pub initialized: bool,
    book: Option<Box<dyn Any + Send>>,
}

impl ReplayContinuation {
    pub fn book<T: Default + Send + 'static>(&mut self) -> &mut T {
        self.book
            .get_or_insert_with(|| Box::<T>::default())
            .downcast_mut()
            .expect("one parser state type per replay instrument")
    }
}
