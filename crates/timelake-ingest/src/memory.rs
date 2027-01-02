//! What batches take in memory: how much the pipeline holds, and how much one batch may take while
//! it is decoded.

use std::collections::HashSet;
use std::io;
use std::ptr::NonNull;
use std::sync::Arc;

use timelake::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, ByteView, GenericByteArray, GenericByteViewArray, OffsetSizeTrait,
    RecordBatch, UInt32Array,
};
use timelake::arrow::buffer::{Buffer, NullBuffer};
use timelake::arrow::compute::take_record_batch;
use timelake::arrow::datatypes::{ArrowNativeType, ByteArrayType, ByteViewType, DataType, Fields};
use timelake::arrow::downcast_dictionary_array;

use crate::room::Room;

/// The memory a batch may take while it is decoded. Its size as received says little: a few bytes
/// of JSON make a row of every column, and Arrow can compress values or refer to one many times.
#[derive(Clone, Debug)]
pub(crate) struct Budget {
    room: Arc<Room>,
    /// How much of it other messages of the batch have taken.
    held: usize,
    used: usize,
}

impl Budget {
    /// `limit` bytes, without having to share them.
    #[cfg(any(test, feature = "_broker"))]
    pub(crate) fn new(limit: usize) -> Self {
        Self::after(0, Arc::new(Room::one_of(1, limit).0))
    }

    /// All of `room`, for messages of a batch of which others are read already, and take `held` bytes.
    pub(crate) fn after(held: usize, room: Arc<Room>) -> Self {
        Self { room, held, used: held }
    }

    /// The whole room again, for what takes the place of something, or is only there for a moment.
    pub(crate) fn anew(&self) -> Self {
        Self::after(0, self.room.clone())
    }

    /// Counts `bytes`, or says that the batch takes too much. Waits for the batch's turn if it takes more
    /// than its share.
    pub(crate) fn take(&mut self, bytes: usize) -> Result<(), String> {
        let used = self.used.saturating_add(bytes);
        if !self.room.allows(used) {
            let others = if self.held > 0 { " together with other messages of its batch" } else { "" };
            return Err(format!(
                "it takes more than {} bytes in memory{others} (limits.max_held_bytes); send smaller batches",
                self.room.limit
            ));
        }
        self.room.wait_for(used)?;
        self.used = used;
        Ok(())
    }

    /// Errs if `bytes` more would be too much, without counting them.
    pub(crate) fn check(&self, bytes: usize) -> Result<(), String> {
        self.clone().take(bytes)
    }
}

/// Text that is written until its budget is used up.
#[derive(Debug)]
pub(crate) struct Limited<'b> {
    pub text: Vec<u8>,
    budget: &'b mut Budget,
    /// Why writing failed, if it was for the budget.
    pub over: Option<String>,
}

impl<'b> Limited<'b> {
    pub(crate) fn new(budget: &'b mut Budget) -> Self {
        Self { text: vec![], budget, over: None }
    }
}

impl io::Write for Limited<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Err(why) = self.budget.take(bytes.len()) {
            self.over = Some(why);
            return Err(io::Error::other("too much text"));
        }
        self.text.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Bytes `batches` keep in memory. Arrays share allocations, as the columns of an IPC message and
/// the slices of a batch do: each counts once.
pub(crate) fn held(batches: &[RecordBatch]) -> usize {
    let mut counted = HashSet::new();
    columns(batches).map(|data| allocations(&data, &mut counted)).sum()
}

fn allocations(data: &ArrayData, counted: &mut HashSet<NonNull<u8>>) -> usize {
    let buffers = data.buffers().iter().chain(data.nulls().map(NullBuffer::buffer));
    let new = buffers.filter(|b| counted.insert(b.data_ptr()));
    // Memory that Arrow didn't allocate has a capacity of 0.
    let own: usize = new.map(|b| b.capacity().max(b.len())).sum();
    let children: usize = data.child_data().iter().map(|child| allocations(child, counted)).sum();
    size_of::<ArrayData>() + own + children
}

/// Bytes the rows of `batches` need, whatever else is in the same memory: what a copy of them takes.
pub(crate) fn used(batches: &[RecordBatch]) -> usize {
    let used = |column: &ArrayRef| {
        let data = column.to_data();
        let rows = data.get_slice_memory_size().unwrap_or_else(|_| data.get_array_memory_size());
        // Arrow counts all that views point into, by its capacity.
        let rows = rows.saturating_sub(viewed(&data, Buffer::capacity));
        // Of one row in a thousand columns, this is most.
        let rows = rows.saturating_add(size_of::<ArrayData>().saturating_mul(arrays(&data)));
        rows.saturating_add(match column.data_type() {
            DataType::Utf8View => column.as_string_view().total_buffer_bytes_used(),
            DataType::BinaryView => column.as_binary_view().total_buffer_bytes_used(),
            _ => viewed(&data, |texts| texts.capacity().max(texts.len())),
        })
    };
    batches.iter().flat_map(RecordBatch::columns).map(used).fold(0, usize::saturating_add)
}

/// How many arrays `data` is made of.
fn arrays(data: &ArrayData) -> usize {
    1 + data.child_data().iter().map(arrays).sum::<usize>()
}

/// Bytes that views inside of `data` point into, where a buffer has `bytes`. A copy of such rows keeps all of them.
fn viewed(data: &ArrayData, bytes: fn(&Buffer) -> usize) -> usize {
    let views = matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView);
    let texts = data.buffers().iter().skip(1).filter(|_| views).map(bytes);
    texts.chain(data.child_data().iter().map(|child| viewed(child, bytes))).fold(0, usize::saturating_add)
}

fn columns(batches: &[RecordBatch]) -> impl Iterator<Item = ArrayData> + '_ {
    batches.iter().flat_map(RecordBatch::columns).map(Array::to_data)
}

/// Bytes of a copy of `batches`, if they keep much more than that in memory.
fn worth_a_copy(batches: &[RecordBatch]) -> Option<usize> {
    let used = used(batches);
    (held(batches) > used.saturating_mul(2).saturating_add(64 << 10)).then_some(used)
}

/// Bytes `batches` keep in memory once they are [`compact`].
pub(crate) fn compacted(batches: &[RecordBatch]) -> usize {
    worth_a_copy(batches).unwrap_or_else(|| held(batches))
}

/// `batches`, copied if they keep much more in memory than they need: a few rows left of a large
/// batch would keep all of it until their commit.
pub(crate) fn compact(batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    if worth_a_copy(&batches).is_none() {
        return batches;
    }
    let copy = |batch: &RecordBatch| {
        let rows = u32::try_from(batch.num_rows()).ok()?;
        let copy = take_record_batch(batch, &UInt32Array::from_iter_values(0..rows)).ok()?;
        // Views were copied, and what they point into wasn't.
        let own = |column: &ArrayRef| match column.data_type() {
            DataType::Utf8View => Arc::new(column.as_string_view().gc()) as ArrayRef,
            DataType::BinaryView => Arc::new(column.as_binary_view().gc()),
            _ => column.clone(),
        };
        RecordBatch::try_new(copy.schema(), copy.columns().iter().map(own).collect()).ok()
    };
    batches.iter().map(copy).collect::<Option<_>>().unwrap_or(batches)
}

/// Bytes a row of `fields` takes, without the text and lists of its values.
pub(crate) fn row_width(fields: &Fields) -> usize {
    fields.iter().map(|f| width(f.data_type())).fold(0, usize::saturating_add)
}

fn width(data_type: &DataType) -> usize {
    match data_type {
        DataType::Boolean | DataType::Null => 1,
        DataType::FixedSizeBinary(n) => usize::try_from(*n).unwrap_or(0),
        DataType::Struct(fields) => row_width(fields),
        DataType::FixedSizeList(item, n) => width(item.data_type()).saturating_mul(usize::try_from(*n).unwrap_or(0)),
        // The others are offsets or views.
        _ => data_type.primitive_width().unwrap_or(size_of::<ByteView>()),
    }
}

/// Bytes the values of `batches` take when each is written out. A dictionary or a view needs a few
/// bytes per row to repeat a long value. `None` if there is a type that no column takes.
pub(crate) fn written_out<'b>(batches: impl IntoIterator<Item = &'b RecordBatch>) -> Option<usize> {
    batches.into_iter().try_fold(0_usize, |sum, batch| Some(sum.saturating_add(values(batch.columns())?)))
}

fn values(arrays: &[ArrayRef]) -> Option<usize> {
    arrays.iter().try_fold(0_usize, |sum, array| Some(sum.saturating_add(values_of(array)?)))
}

/// Like [`written_out`], for one column.
pub(crate) fn values_of(array: &ArrayRef) -> Option<usize> {
    Some(match array.data_type() {
        DataType::Dictionary(..) => {
            let dictionary = array.as_any_dictionary();
            // Read into another type as a whole, whichever of them rows refer to.
            let views = matches!(dictionary.values().data_type(), DataType::Utf8View | DataType::BinaryView);
            let whole = if views { values_of(dictionary.values())? } else { 0 };
            let rows = match lengths(dictionary.values())? {
                Lengths::Same(length) => array.len().saturating_mul(length),
                // The rows that are null have no key, or one of any size.
                Lengths::Each(length) => downcast_dictionary_array!(
                    array => array.keys_iter().flatten().map(length).sum(),
                    _ => return None
                ),
            };
            whole.saturating_add(rows)
        }
        DataType::Struct(_) => values(array.as_struct().columns())?,
        DataType::Map(..) => values(array.as_map().entries().columns())?,
        DataType::FixedSizeList(..) => values_of(array.as_fixed_size_list().values())?,
        DataType::Utf8 => spanned(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => spanned(array.as_string::<i64>().value_offsets()),
        DataType::Binary => spanned(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => spanned(array.as_binary::<i64>().value_offsets()),
        DataType::List(_) => items(array.as_list::<i32>().values(), array.as_list::<i32>().value_offsets())?,
        DataType::LargeList(_) => items(array.as_list::<i64>().values(), array.as_list::<i64>().value_offsets())?,
        _ => match lengths(array)? {
            Lengths::Same(length) => array.len().saturating_mul(length),
            Lengths::Each(length) => (0..array.len()).map(length).sum(),
        },
    })
}

/// Bytes between the first and the last of `offsets`.
fn spanned<O: OffsetSizeTrait>(offsets: &[O]) -> usize {
    offsets.last().zip(offsets.first()).map_or(0, |(last, first)| last.as_usize() - first.as_usize())
}

/// The items of the lists between `offsets`, of which a slice has fewer than `items`.
fn items<O: OffsetSizeTrait>(items: &ArrayRef, offsets: &[O]) -> Option<usize> {
    let (first, last) = (offsets.first()?.as_usize(), offsets.last()?.as_usize());
    values_of(&items.slice(first, last - first))
}

/// How many bytes the values of an array have.
enum Lengths<'a> {
    Same(usize),
    /// By position.
    Each(Box<dyn Fn(usize) -> usize + 'a>),
}

/// `None` if the values have values in them.
fn lengths(array: &ArrayRef) -> Option<Lengths<'_>> {
    fn of<T: ByteArrayType>(array: &GenericByteArray<T>) -> Lengths<'_> {
        Lengths::Each(Box::new(|i| if array.is_null(i) { 0 } else { array.value_length(i).as_usize() }))
    }

    fn of_view<T: ByteViewType>(array: &GenericByteViewArray<T>) -> Lengths<'_> {
        let length = |i| ByteView::from(array.views()[i]).length as usize;
        Lengths::Each(Box::new(move |i| if array.is_null(i) { 0 } else { length(i) }))
    }

    Some(match array.data_type() {
        DataType::Utf8 => of(array.as_string::<i32>()),
        DataType::LargeUtf8 => of(array.as_string::<i64>()),
        DataType::Binary => of(array.as_binary::<i32>()),
        DataType::LargeBinary => of(array.as_binary::<i64>()),
        DataType::Utf8View => of_view(array.as_string_view()),
        DataType::BinaryView => of_view(array.as_binary_view()),
        // Nulls take what the table's type does.
        DataType::Null => Lengths::Same(size_of::<ByteView>()),
        DataType::Boolean => Lengths::Same(1),
        DataType::FixedSizeBinary(n) => Lengths::Same(usize::try_from(*n).ok()?),
        other => Lengths::Same(other.primitive_width()?),
    })
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{DictionaryArray, Int32Array, Int64Array, NullArray, StringArray, StringViewArray};
    use timelake::arrow::compute::cast;
    use timelake::arrow::datatypes::Field;
    use timelake::arrow::ipc::reader::StreamReader;
    use timelake::arrow::ipc::writer::StreamWriter;

    use super::*;

    fn batch(columns: impl IntoIterator<Item = ArrayRef>) -> RecordBatch {
        let named = columns.into_iter().enumerate().map(|(i, c)| (format!("c{i}"), c));
        RecordBatch::try_from_iter(named).unwrap()
    }

    /// The columns of an IPC message share one allocation, and so do the slices of a batch.
    #[test]
    fn shared_memory_counts_once() {
        let numbers = |c| Arc::new(Int64Array::from_iter_values(c..c + 1_000)) as ArrayRef;
        let wide = batch((0..20).map(numbers));
        let mut ipc = StreamWriter::try_new(vec![], &wide.schema()).unwrap();
        ipc.write(&wide).unwrap();
        let ipc = ipc.into_inner().unwrap();
        let read: Vec<_> = StreamReader::try_new(&ipc[..], None).unwrap().map(Result::unwrap).collect();
        let least = 20 * 8_000;
        for batches in [vec![wide.clone()], read, (0..10).map(|i| wide.slice(i * 100, 100)).collect()] {
            let (held, used) = (held(&batches), used(&batches));
            assert!((least..2 * least).contains(&held), "{} batches hold {held}", batches.len());
            assert!((least..=held).contains(&used), "{} batches use {used} of {held}", batches.len());
        }
    }

    /// A few rows of a large batch don't keep all of it.
    #[test]
    fn small_slices_are_copied() {
        let large = batch([Arc::new(Int64Array::from_iter_values(0..100_000)) as ArrayRef]);
        let few = vec![large.slice(10, 5), large.slice(500, 5)];
        assert!(used(&few) < 1_000 && held(&few) > 800_000);
        let copies = compact(few.clone());
        assert_eq!(copies, few);
        assert!(held(&copies) < 2_000, "{}", held(&copies));
        let whole = vec![large];
        assert_eq!(held(&compact(whole.clone())), held(&whole));
        // What it counts with is what it keeps, also if there is little in many columns.
        let wide = batch((0..1_000).map(|i| Arc::new(Int64Array::from(vec![i])) as ArrayRef));
        assert!(used(std::slice::from_ref(&wide)) * 2 > held(&[wide]));
    }

    /// A copy of views takes the text they point to with it, and no more.
    #[test]
    fn small_slices_of_views_are_copied() {
        let texts: Vec<_> = (0..10_000).map(|i| format!("a text too long for a view, number {i}")).collect();
        let views: ArrayRef = Arc::new(StringViewArray::from(texts));
        let large = batch([views.clone()]);
        let few = vec![large.slice(10, 5)];
        assert!(used(&few) < 1_000 && held(&few) > 400_000);
        let copies = compact(few.clone());
        assert_eq!(copies, few);
        assert!(held(&copies) < 2_000, "{}", held(&copies));
        // Those inside other columns can't be: such a slice counts with all of the text.
        let dictionary = DictionaryArray::new(Int32Array::from(vec![7]), views);
        let few = vec![batch([Arc::new(dictionary) as ArrayRef])];
        assert!(used(&few) > 400_000 && held(&compact(few.clone())) == held(&few));
    }

    /// Rows that are null take no text, whatever value they were given.
    #[test]
    fn null_values_have_no_text() {
        let long = StringArray::from(vec!["x".repeat(1_000)]);
        let keys = Int32Array::from(vec![None, Some(0), None]);
        let views = StringViewArray::from(vec!["x".repeat(1_000); 3]);
        let (views, texts, _) = views.into_parts();
        let one = NullBuffer::from(vec![false, true, false]);
        for array in [
            Arc::new(DictionaryArray::new(keys, Arc::new(long))) as ArrayRef,
            Arc::new(StringViewArray::new(views, texts, Some(one))),
        ] {
            assert_eq!(written_out(&[batch([array.clone()])]), Some(1_000), "{}", array.data_type());
        }
        let none = StringArray::from(vec![None::<&str>]);
        let nulls = DictionaryArray::new(Int32Array::from(vec![0; 3]), Arc::new(none));
        assert_eq!(written_out(&[batch([Arc::new(nulls) as ArrayRef])]), Some(0));
    }

    /// Repeated values count each time, since that is what storing or printing them takes.
    #[test]
    fn repeated_values_are_written_out() {
        let long: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1_000); 200]));
        let dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let repeated = batch([cast(&long, &dictionary).unwrap()]);
        assert!(used(std::slice::from_ref(&repeated)) < 2_000);
        for (array, expected) in [
            (cast(&long, &dictionary).unwrap(), 200_000),
            (cast(&long, &DataType::Utf8View).unwrap(), 200_000),
            (long.slice(5, 2), 2_000),
            (Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef, 24),
            (Arc::new(NullArray::new(5)) as ArrayRef, 80),
        ] {
            assert_eq!(written_out(&[batch([array.clone()])]), Some(expected), "{}", array.data_type());
        }
        let runs = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true)),
        );
        assert_eq!(written_out(&[batch([cast(&long, &runs).unwrap()])]), None);
    }

    #[test]
    fn a_budget_ends() {
        let mut budget = Budget::new(10);
        budget.take(6).unwrap();
        assert!(budget.check(5).is_err() && budget.check(4).is_ok());
        assert!(budget.take(5).unwrap_err().contains("10 bytes"));
        budget.take(4).unwrap();
        assert!(budget.take(usize::MAX).is_err());
    }
}
