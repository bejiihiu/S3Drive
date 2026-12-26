//! Fixed-size chunk planning and splitting.
//!
//! One rule everywhere: chunk `i` is `[i*chunk_size, min((i+1)*chunk_size,
//! size))`, the last chunk may be shorter, and a zero-byte file has zero
//! chunks (its manifest carries `chunks: []`). A file no larger than one
//! chunk is a single chunk.
//!
//! [`plan_chunks`] is the geometry-only plan (no allocation of the chunk
//! count). [`split_slice`] and [`split_bytes`] hand back zero-copy views of a
//! buffer that is already in memory; [`ChunkSplitter`] streams from any
//! [`std::io::Read`] into owned [`bytes::Bytes`] chunks so a large file never
//! sits in memory whole.

use std::io::{ErrorKind, Read};

use bytes::Bytes;
use s3drive_manifest::{ALLOWED_CHUNK_SIZES, MAX_CHUNK_SIZE, MAX_CHUNKS_PER_FILE};

use crate::errors::ChunkError;

/// One chunk's place in a file: index, byte offset and length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkSpan {
    /// Zero-based position in the file; matches `ManifestChunk::index`.
    pub index: u64,
    /// Byte offset of the chunk in the file.
    pub offset: u64,
    /// Chunk length in bytes: equal to `chunk_size` except for the last
    /// chunk, which may be shorter. Never zero.
    pub size: u32,
}

/// The geometry of a file split into fixed-size chunks.
///
/// Build it with [`plan_chunks`]. The plan is cheap to copy and does not hold
/// the spans themselves; iterate [`ChunkPlan::spans`] or ask for one
/// [`ChunkPlan::span`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkPlan {
    file_size: u64,
    chunk_size: u64,
    count: u64,
}

impl ChunkPlan {
    /// Logical file size the plan was built for.
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Chunk size profile the plan was built for.
    pub fn chunk_size(&self) -> u64 {
        self.chunk_size
    }

    /// Number of chunks: zero for a zero-byte file, never above
    /// [`MAX_CHUNKS_PER_FILE`].
    pub fn len(&self) -> u64 {
        self.count
    }

    /// True for a zero-byte file (no chunks, manifest with `chunks: []`).
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Iterate the spans in file order.
    pub fn spans(&self) -> ChunkSpans {
        ChunkSpans {
            file_size: self.file_size,
            chunk_size: self.chunk_size,
            count: self.count,
            next: 0,
        }
    }

    /// The span at `index`, `None` past the end.
    pub fn span(&self, index: u64) -> Option<ChunkSpan> {
        if index >= self.count {
            return None;
        }
        let offset = index.checked_mul(self.chunk_size)?;
        let end = offset.saturating_add(self.chunk_size).min(self.file_size);
        let size = u32::try_from(end.checked_sub(offset)?).ok()?;
        Some(ChunkSpan {
            index,
            offset,
            size,
        })
    }
}

/// Iterator over the spans of a [`ChunkPlan`], in file order.
#[derive(Debug, Clone)]
pub struct ChunkSpans {
    file_size: u64,
    chunk_size: u64,
    count: u64,
    next: u64,
}

impl Iterator for ChunkSpans {
    type Item = ChunkSpan;

    fn next(&mut self) -> Option<ChunkSpan> {
        if self.next >= self.count {
            return None;
        }
        let plan = ChunkPlan {
            file_size: self.file_size,
            chunk_size: self.chunk_size,
            count: self.count,
        };
        let span = plan.span(self.next)?;
        self.next += 1;
        Some(span)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = usize::try_from(self.count.saturating_sub(self.next)).unwrap_or(usize::MAX);
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for ChunkSpans {}

/// Check that `chunk_size` is one of the five allowed profiles.
fn check_chunk_size(chunk_size: u64) -> Result<(), ChunkError> {
    if !ALLOWED_CHUNK_SIZES.contains(&chunk_size) {
        return Err(ChunkError::InvalidPolicy(format!(
            "chunk_size {chunk_size} is not one of the allowed profiles: 4MiB, 8MiB, 16MiB, 32MiB or 64MiB"
        )));
    }
    debug_assert!(chunk_size <= MAX_CHUNK_SIZE);
    Ok(())
}

/// Plan how `file_size` bytes split into chunks of `chunk_size`.
///
/// `chunk_size` must be one of 4, 8, 16, 32 or 64 MiB. A zero-byte file has
/// an empty plan; a file no larger than one chunk is one chunk; all but the
/// last chunk are exactly `chunk_size`.
///
/// # Errors
///
/// - [`ChunkError::InvalidPolicy`] for a chunk size outside the profiles;
/// - [`ChunkError::Limit`] when the file needs more than
///   [`MAX_CHUNKS_PER_FILE`] chunks (checked with division, so no overflow
///   and no allocation on huge sizes).
pub fn plan_chunks(file_size: u64, chunk_size: u64) -> Result<ChunkPlan, ChunkError> {
    check_chunk_size(chunk_size)?;
    let count = if file_size == 0 {
        0
    } else {
        file_size.div_ceil(chunk_size)
    };
    if count > u64::from(MAX_CHUNKS_PER_FILE) {
        return Err(ChunkError::Limit {
            what: "chunks per file",
            limit: MAX_CHUNKS_PER_FILE as usize,
            found: usize::try_from(count).unwrap_or(usize::MAX),
        });
    }
    Ok(ChunkPlan {
        file_size,
        chunk_size,
        count,
    })
}

/// Split an in-memory slice into borrowed chunk slices (zero copy).
///
/// # Errors
///
/// Whatever [`plan_chunks`] refuses for the slice length and chunk size.
pub fn split_slice(data: &[u8], chunk_size: u64) -> Result<Vec<&[u8]>, ChunkError> {
    let plan = plan_chunks(data.len() as u64, chunk_size)?;
    let mut chunks = Vec::with_capacity(usize::try_from(plan.len()).unwrap_or(usize::MAX));
    for span in plan.spans() {
        let start = usize::try_from(span.offset)
            .map_err(|_| ChunkError::Chunking("chunk offset does not fit in memory".to_owned()))?;
        let end = start
            .checked_add(span.size as usize)
            .ok_or_else(|| ChunkError::Chunking("chunk end offset overflowed".to_owned()))?;
        let chunk = data
            .get(start..end)
            .ok_or_else(|| ChunkError::Chunking("chunk span is outside the buffer".to_owned()))?;
        chunks.push(chunk);
    }
    Ok(chunks)
}

/// Split [`Bytes`] into zero-copy [`Bytes`] chunks: each returned value is a
/// slice handle on the same allocation.
///
/// # Errors
///
/// Whatever [`plan_chunks`] refuses for the buffer length and chunk size.
pub fn split_bytes(data: &Bytes, chunk_size: u64) -> Result<Vec<Bytes>, ChunkError> {
    let plan = plan_chunks(data.len() as u64, chunk_size)?;
    let mut chunks = Vec::with_capacity(usize::try_from(plan.len()).unwrap_or(usize::MAX));
    for span in plan.spans() {
        let start = usize::try_from(span.offset)
            .map_err(|_| ChunkError::Chunking("chunk offset does not fit in memory".to_owned()))?;
        let end = start
            .checked_add(span.size as usize)
            .ok_or_else(|| ChunkError::Chunking("chunk end offset overflowed".to_owned()))?;
        if end > data.len() {
            return Err(ChunkError::Chunking(
                "chunk span is outside the buffer".to_owned(),
            ));
        }
        chunks.push(data.slice(start..end));
    }
    Ok(chunks)
}

/// Streaming splitter: reads a [`std::io::Read`] source and yields fixed-size
/// [`Bytes`] chunks without buffering the whole file.
///
/// A stream shorter than `chunk_size` yields one chunk; a zero-byte stream
/// yields none; the chunk count is capped at [`MAX_CHUNKS_PER_FILE`]. A read
/// error surfaces as [`ChunkError::Io`]; an allocation of at most one chunk
/// buffer is made per call.
pub struct ChunkSplitter<R> {
    reader: R,
    chunk_size: usize,
    produced: u64,
    done: bool,
}

impl<R: Read> ChunkSplitter<R> {
    /// Wrap `reader`; rejects a chunk size outside the five profiles.
    ///
    /// # Errors
    ///
    /// [`ChunkError::InvalidPolicy`] for a chunk size outside the profiles.
    pub fn new(reader: R, chunk_size: u64) -> Result<Self, ChunkError> {
        check_chunk_size(chunk_size)?;
        let chunk_size = usize::try_from(chunk_size)
            .map_err(|_| ChunkError::Chunking("chunk_size does not fit in memory".to_owned()))?;
        Ok(Self {
            reader,
            chunk_size,
            produced: 0,
            done: false,
        })
    }

    /// How many chunks have been yielded so far.
    pub fn produced(&self) -> u64 {
        self.produced
    }

    /// Read the next chunk, or `None` at end of stream.
    ///
    /// Fills a fresh buffer up to `chunk_size`, retrying short reads and
    /// `Interrupted`; a stream ending on a single chunk boundary does not
    /// yield a trailing empty chunk.
    ///
    /// # Errors
    ///
    /// [`ChunkError::Io`] for a reader failure and [`ChunkError::Limit`] when
    /// the stream would produce more than [`MAX_CHUNKS_PER_FILE`] chunks.
    pub fn next_chunk(&mut self) -> Result<Option<Bytes>, ChunkError> {
        if self.done {
            return Ok(None);
        }
        let mut buf = vec![0u8; self.chunk_size];
        let mut filled = 0;
        while filled < self.chunk_size {
            match self.reader.read(&mut buf[filled..]) {
                Ok(0) => {
                    self.done = true;
                    break;
                }
                Ok(read) => filled += read,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(ChunkError::Io(error)),
            }
        }
        if filled == 0 {
            self.done = true;
            return Ok(None);
        }
        self.produced = self.produced.saturating_add(1);
        if self.produced > u64::from(MAX_CHUNKS_PER_FILE) {
            self.done = true;
            return Err(ChunkError::Limit {
                what: "chunks per file",
                limit: MAX_CHUNKS_PER_FILE as usize,
                found: usize::try_from(self.produced).unwrap_or(usize::MAX),
            });
        }
        buf.truncate(filled);
        Ok(Some(Bytes::from(buf)))
    }
}

impl<R: Read> Iterator for ChunkSplitter<R> {
    type Item = Result<Bytes, ChunkError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_chunk() {
            Ok(Some(chunk)) => Some(Ok(chunk)),
            Ok(None) => None,
            Err(error) => {
                self.done = true;
                Some(Err(error))
            }
        }
    }
}
