use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io;

use crate::record::StoredRecord;

pub(crate) type Source<'a> = Box<dyn Iterator<Item = io::Result<StoredRecord>> + 'a>;
type Entry = Reverse<(Vec<u8>, usize, Option<Vec<u8>>)>;

// Lower source indices win ties. Consume older versions even when the winner is a tombstone.
pub(crate) fn visit(
    mut sources: Vec<Source<'_>>,
    end: Option<&[u8]>,
    mut emit: impl FnMut(Vec<u8>, Option<Vec<u8>>) -> io::Result<()>,
) -> io::Result<()> {
    let mut heap = BinaryHeap::<Entry>::new();
    for (id, source) in sources.iter_mut().enumerate() {
        advance(&mut heap, source, id)?;
    }
    while let Some(Reverse((key, id, value))) = heap.pop() {
        if end.is_some_and(|end| key.as_slice() >= end) {
            break;
        }
        advance(&mut heap, &mut sources[id], id)?;
        while heap
            .peek()
            .is_some_and(|Reverse((next, _, _))| *next == key)
        {
            let Reverse((_, old, _)) = heap.pop().unwrap();
            advance(&mut heap, &mut sources[old], old)?;
        }
        emit(key, value)?;
    }
    Ok(())
}

fn advance(heap: &mut BinaryHeap<Entry>, source: &mut Source<'_>, id: usize) -> io::Result<()> {
    if let Some(record) = source.next().transpose()? {
        heap.push(Reverse((record.key, id, record.value)));
    }
    Ok(())
}
