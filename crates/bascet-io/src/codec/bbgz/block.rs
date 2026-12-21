use bascet_core::ArenaSlice;

use crate::{
    BBGZCompressionJob, BBGZHeader, BBGZTrailer, BBGZWriter,
    codec::bbgz::consts::{MAX_SIZEOF_RAW_BLOCKusize, SIZEOF_MARKER_DEFLATE_ALIGN_BYTESusize},
};

pub struct BBGZWriteBlock<'a> {
    inner_compressor: &'a mut BBGZWriter,
    inner_header: BBGZHeader,
    inner_raw: ArenaSlice<u8>,
    inner_raw_bytes_written: usize,
}

impl<'a> BBGZWriteBlock<'a> {
    pub fn new(compressor: &'a mut BBGZWriter, header: BBGZHeader) -> Self {
        let raw = compressor.alloc_raw();

        BBGZWriteBlock::<'a> {
            inner_compressor: compressor,
            inner_header: header,
            inner_raw: raw,
            inner_raw_bytes_written: 0,
        }
    }

    /// Raw payload bytes one block can hold under this header.
    fn payload_capacity(&self) -> usize {
        MAX_SIZEOF_RAW_BLOCKusize
            .saturating_sub(
                self.inner_header.size()
                    + SIZEOF_MARKER_DEFLATE_ALIGN_BYTESusize
                    + BBGZTrailer::SSIZE,
            )
            .min(self.inner_raw.len())
            .max(1)
    }

    pub fn reserve(&mut self, size: usize) {
        let hsize = self.inner_raw_bytes_written
            + self.inner_header.size()
            + SIZEOF_MARKER_DEFLATE_ALIGN_BYTESusize
            + BBGZTrailer::SSIZE;

        if size + hsize > MAX_SIZEOF_RAW_BLOCKusize && self.inner_raw_bytes_written > 0 {
            let new_raw = self.inner_compressor.alloc_raw();
            let mut send_raw = std::mem::replace(&mut self.inner_raw, new_raw);
            unsafe {
                send_raw = send_raw.truncate(self.inner_raw_bytes_written);
                let send_job = BBGZCompressionJob {
                    header: self.inner_header.clone(),
                    raw: send_raw,
                };
                self.inner_compressor.submit_compress(send_job);
            }
            self.inner_raw_bytes_written = 0;
        }
    }
}

impl<'a> std::io::Write for BBGZWriteBlock<'a> {
    /// Append to the current block. A record larger than one block (long reads)
    /// continues in further blocks with the same header; it used to be copied
    /// past the end of the raw buffer.
    fn write(&mut self, mut buf: &[u8]) -> std::io::Result<usize> {
        let total = buf.len();
        while !buf.is_empty() {
            let capacity = self.payload_capacity();
            if self.inner_raw_bytes_written >= capacity {
                self.flush()?;
                continue;
            }
            let n = (capacity - self.inner_raw_bytes_written).min(buf.len());
            let raw_buf = self.inner_raw.as_mut_slice();
            raw_buf[self.inner_raw_bytes_written..self.inner_raw_bytes_written + n]
                .copy_from_slice(&buf[..n]);
            self.inner_raw_bytes_written += n;
            buf = &buf[n..];
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.inner_raw_bytes_written > 0 {
            let new_raw = self.inner_compressor.alloc_raw();
            let mut send_raw = std::mem::replace(&mut self.inner_raw, new_raw);
            unsafe {
                send_raw = send_raw.truncate(self.inner_raw_bytes_written);
                let send_job = BBGZCompressionJob {
                    header: self.inner_header.clone(),
                    raw: send_raw,
                };
                self.inner_compressor.submit_compress(send_job);
            }
            self.inner_raw_bytes_written = 0;
        }

        Ok(())
    }
}
