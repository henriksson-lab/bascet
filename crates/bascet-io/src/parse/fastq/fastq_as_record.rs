use crate::fastq;
use bascet_core::*;

impl Parse<ArenaSlice<u8>> for crate::Fastq {
    type Item = fastq::Record;

    fn parse_aligned(&mut self, decoded: &ArenaSlice<u8>) -> ParseResult<Self::Item> {
        let cursor = self.inner_cursor;
        // SAFETY: cursor is maintained internally and always valid
        let buf_cursor = unsafe { decoded.as_slice().get_unchecked(cursor..) };

        let mut iter_newline = memchr::memchr_iter(b'\n', buf_cursor);
        let pos_newline = match (
            iter_newline.next(),
            iter_newline.next(),
            iter_newline.next(),
            iter_newline.next(),
        ) {
            (Some(p0), Some(p1), Some(p2), Some(p3)) => [p0, p1, p2, p3],
            (_, _, _, _) => {
                // NOTE: encountering a partial record indicates either end of block
                //       or a malformed file. Here we assume it is end of block
                //       if parse_spanning cannot build a complete record, however it is
                //       very likely a malformed file
                return ParseResult::Partial;
            }
        };

        self.inner_cursor = self
            .inner_cursor
            .checked_add(pos_newline[3] + 1)
            .expect("overflow");

        // SAFETY: pos_newline[3] was found by memchr in buf_cursor
        let buf_record = unsafe { buf_cursor.get_unchecked(..pos_newline[3]) };
        let fastq_record =
            unsafe { fastq::Record::from_raw(buf_record, pos_newline, decoded.clone_view()) };
        ParseResult::Full(fastq_record)
    }

    fn parse_finish(&mut self) -> ParseResult<Self::Item> {
        ParseResult::Finished
    }

    fn parse_spanning<FA>(
        &mut self,
        decoded_spanning_tail: &ArenaSlice<u8>,
        decoded_spanning_head: &ArenaSlice<u8>,
        mut alloc: FA,
    ) -> ParseResult<Self::Item>
    where
        FA: FnMut(usize) -> ArenaSlice<u8>,
    {
        let slice_tail = decoded_spanning_tail.as_slice();
        let slice_head = decoded_spanning_head.as_slice();
        // NOTE: as_ptr_range is [start, end) and [start', end') => end == start'
        let is_contiguous = slice_tail.as_ptr_range().end == slice_head.as_ptr_range().start;

        // SAFETY: inner_cursor is maintained internally and always valid
        let tail_remaining = unsafe { slice_tail.get_unchecked(self.inner_cursor..) };
        let tail_len = tail_remaining.len();

        let mut iter_tail = memchr::memchr_iter(b'\n', tail_remaining);
        let mut iter_head = memchr::memchr_iter(b'\n', slice_head);

        // NOTE: if tail and head together do not hold a complete record, the record spans more
        //       than two blocks (long reads). Partial makes the stream extend the tail with the
        //       next block and call again.
        let (pos_newline_combined, head_len) =
            match (iter_tail.next(), iter_tail.next(), iter_tail.next()) {
                (Some(t0), Some(t1), Some(t2)) => match iter_head.next() {
                    Some(h3) => ([t0, t1, t2, tail_len + h3], h3 + 1),
                    _ => return ParseResult::Partial, //record spans more than two blocks
                },
                (Some(t0), Some(t1), None) => match (iter_head.next(), iter_head.next()) {
                    (Some(h2), Some(h3)) => ([t0, t1, tail_len + h2, tail_len + h3], h3 + 1),
                    _ => return ParseResult::Partial,
                },
                (Some(t0), None, None) => {
                    match (iter_head.next(), iter_head.next(), iter_head.next()) {
                        (Some(h1), Some(h2), Some(h3)) => {
                            ([t0, tail_len + h1, tail_len + h2, tail_len + h3], h3 + 1)
                        }
                        _ => return ParseResult::Partial,
                    }
                }
                (None, None, None) => {
                    match (
                        iter_head.next(),
                        iter_head.next(),
                        iter_head.next(),
                        iter_head.next(),
                    ) {
                        (Some(h0), Some(h1), Some(h2), Some(h3)) => (
                            [tail_len + h0, tail_len + h1, tail_len + h2, tail_len + h3],
                            h3 + 1,
                        ),
                        _ => return ParseResult::Partial,
                    }
                }
                _ => unreachable!(),
            };

        let fastq_record = if is_contiguous {
            // Create view spanning both buffers
            let combined_slice =
                unsafe { std::slice::from_raw_parts(tail_remaining.as_ptr(), tail_len + head_len) };
            let mut record = unsafe {
                fastq::Record::from_raw(
                    combined_slice,
                    pos_newline_combined,
                    decoded_spanning_tail.clone_view(),
                )
            };
            // Add head arena view => both arenas must be kept alive
            record
                .arena_backing
                .push(decoded_spanning_head.clone_view());
            record
        } else {
            // Allocate scratch and copy
            let mut scratch = alloc(tail_len + head_len);
            let scratch_slice = scratch.as_mut_slice();

            unsafe {
                std::ptr::copy_nonoverlapping(
                    tail_remaining.as_ptr(),
                    scratch_slice.as_mut_ptr(),
                    tail_len,
                );
                // SAFETY: head_len was calculated from memchr results in slice_head
                std::ptr::copy_nonoverlapping(
                    slice_head.get_unchecked(..head_len).as_ptr(),
                    scratch_slice.as_mut_ptr().add(tail_len),
                    head_len,
                );
            }

            unsafe {
                fastq::Record::from_raw(
                    scratch.as_slice(),
                    pos_newline_combined,
                    scratch.clone_view(),
                )
            }
        };

        self.inner_cursor = head_len;
        ParseResult::Full(fastq_record)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use bascet_core::attr::{quality::Q0, sequence::R0};
    use bascet_core::*;
    use bounded_integer::{BoundedU64, BoundedUsize};
    use bytesize::ByteSize;

    /// Write data as standard BGZF blocks of at most `chunk` uncompressed bytes, plus EOF marker
    fn write_bgzf(path: &std::path::Path, data: &[u8], chunk: usize) {
        let mut out = std::fs::File::create(path).unwrap();
        let mut write_block = |raw: &[u8]| {
            let mut enc = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
            enc.write_all(raw).unwrap();
            let cdata = enc.finish().unwrap();
            let bsize = (18 + cdata.len() + 8 - 1) as u16;
            let mut hdr = vec![0x1f, 0x8b, 8, 4, 0, 0, 0, 0, 0, 0xff, 6, 0, b'B', b'C', 2, 0];
            hdr.extend_from_slice(&bsize.to_le_bytes());
            out.write_all(&hdr).unwrap();
            out.write_all(&cdata).unwrap();
            out.write_all(&crc32fast::hash(raw).to_le_bytes()).unwrap();
            out.write_all(&(raw.len() as u32).to_le_bytes()).unwrap();
        };
        for c in data.chunks(chunk) {
            write_block(c);
        }
        write_block(&[]);
    }

    /// Records larger than a decoded block (long reads) span more than two blocks
    #[test]
    fn fastq_record_spanning_many_blocks() {
        let mut expected = Vec::new();
        let mut data = Vec::new();
        for (i, len) in [100usize, 150_000, 80, 70_000, 5, 200].iter().enumerate() {
            let seq: Vec<u8> = (0..*len).map(|j| b"ACGT"[(i + j) % 4]).collect();
            data.extend_from_slice(format!("@r{i}\n").as_bytes());
            data.extend_from_slice(&seq);
            data.extend_from_slice(b"\n+\n");
            data.extend(std::iter::repeat_n(b'I', *len));
            data.push(b'\n');
            expected.push(seq);
        }
        let path = std::env::temp_dir().join(format!("bascet-fastq-span-{}.fq.gz", std::process::id()));
        write_bgzf(&path, &data, 60_000);

        //Parse in a thread: a regression shows up as a hang, which is turned into a failure
        let (tx, rx) = std::sync::mpsc::channel();
        let path2 = path.clone();
        std::thread::spawn(move || {
            let _ = tx.send(parse_all(&path2));
        });
        let got = rx
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("parsing spanning records hung");
        let _ = std::fs::remove_file(&path);
        assert_eq!(got.len(), expected.len());
        assert_eq!(got, expected);
    }

    fn parse_all(path: &std::path::Path) -> Vec<Vec<u8>> {
        let decoder = crate::codec::BBGZDecoder::builder()
            .with_path(path)
            .countof_threads(BoundedU64::new_saturating(1))
            .build();
        let mut stream = Stream::builder()
            .with_decoder(decoder)
            .with_parser(crate::Fastq::builder().build())
            .sizeof_decode_arena(ByteSize::mib(4))
            .sizeof_decode_buffer(ByteSize::mib(64))
            .countof_buffers(BoundedUsize::new_saturating(2))
            .build();
        let mut query = stream.query::<crate::fastq::Record>();
        let mut got = Vec::new();
        while let Ok(Some(rec)) = query.next() {
            let s: &[u8] = rec.get_ref::<R0>();
            let q: &[u8] = rec.get_ref::<Q0>();
            assert_eq!(s.len(), q.len());
            got.push(s.to_vec());
        }
        unsafe {
            stream.shutdown();
        }
        got
    }
}
