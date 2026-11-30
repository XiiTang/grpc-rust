//! Storage for codecs that opt into bounded staging.
use crate::Status;
use bytes::{Buf, Bytes, BytesMut};
use std::{io, ops::Deref};

#[derive(Debug)]
pub(super) struct Buffer {
    pub(super) bytes: BytesMut,
    bounded: bool,
    capacity: usize,
    floor: usize,
    limit: usize,
}

impl Buffer {
    pub(super) fn new(initial: usize, floor: usize, bounded: bool) -> Self {
        Self {
            bytes: if bounded {
                BytesMut::new()
            } else {
                BytesMut::with_capacity(initial)
            },
            bounded,
            capacity: 0,
            floor,
            limit: 0,
        }
    }

    pub(super) fn bounded(&self) -> bool {
        self.bounded
    }

    pub(super) fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    pub(super) fn prepare(&mut self, additional: usize) -> Result<(), Status> {
        if !self.bounded {
            self.bytes.reserve(additional);
            return Ok(());
        }
        let needed = self
            .len()
            .checked_add(additional)
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| Status::internal("codec storage exceeds its bound"))?;
        if self.bytes.try_reclaim(additional) {
            return Ok(());
        }
        let next = needed
            .max(self.floor)
            .max(self.capacity.saturating_mul(2))
            .min(self.limit);
        let mut fresh = BytesMut::with_capacity(next);
        fresh.extend_from_slice(&self.bytes);
        self.bytes = fresh;
        self.capacity = next;
        Ok(())
    }

    pub(super) fn take_batch(&mut self) -> Bytes {
        if self.bounded() {
            let exact = Bytes::copy_from_slice(&self.bytes);
            self.bytes.clear();
            exact
        } else {
            self.bytes.split_to(self.bytes.len()).freeze()
        }
    }
}

impl Deref for Buffer {
    type Target = BytesMut;

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

pub(super) struct Output<'a>(pub(super) &'a mut Buffer, pub(super) usize);
impl io::Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.1.min(bytes.len());
        self.0.prepare(len).map_err(io::Error::other)?;
        self.0.bytes.extend_from_slice(&bytes[..len]);
        self.1 -= len;
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn append(buffer: &mut Buffer, mut data: Bytes) -> Result<(), Status> {
    use bytes::BufMut;
    buffer.prepare(data.remaining())?;
    buffer.bytes.put(&mut data);
    Ok(())
}
