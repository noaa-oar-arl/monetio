pub mod cdump;
pub mod pardump;

use crate::error::{CoreError, CoreResult};

#[inline]
pub fn checked_record_bytes(
    count: i32,
    itemsize: usize,
    remaining: u64,
    path: &str,
    label: &str,
) -> CoreResult<u64> {
    if count < 0 {
        return Err(CoreError::malformed(
            path,
            format!("{label} count {count} is negative"),
        ));
    }
    let bytes = (count as u64)
        .checked_mul(itemsize as u64)
        .ok_or_else(|| CoreError::malformed(path, format!("{label} count {count} overflows")))?;
    if bytes > remaining {
        return Err(CoreError::malformed(
            path,
            format!("{label} count {count} ({bytes} bytes) exceeds {remaining} remaining bytes"),
        ));
    }
    Ok(bytes)
}

#[inline]
pub fn read_i32_be(buf: &[u8], off: usize) -> i32 {
    i32::from_be_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

#[inline]
pub fn read_i16_be(buf: &[u8], off: usize) -> i16 {
    i16::from_be_bytes([buf[off], buf[off + 1]])
}

#[inline]
pub fn read_f32_be(buf: &[u8], off: usize) -> f32 {
    f32::from_be_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}
