pub mod aeronet;
pub mod epa_openaq;
pub mod ghcnh;
pub mod hytraj;
pub mod igra2;
pub mod ish;
pub mod nasa_ames;
pub mod networks;
pub mod pams;
pub mod pandora;
pub mod skynet;
pub mod surfrad;

use std::fs;
use std::io::{BufRead, BufReader, Cursor, Read};

use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::{path_name, read_error, OpenInput};

pub fn open_text(path: &str, open: &OpenInput<'_>) -> CoreResult<Box<dyn BufRead>> {
    let name = path_name(path);
    if name.ends_with(".zip") {
        return Ok(Box::new(Cursor::new(read_decompressed_bytes(path)?)));
    }
    let file = BufReader::new(open(path).map_err(|err| CoreError::io(path, err))?);
    if name.ends_with(".gz") {
        Ok(Box::new(BufReader::new(
            flate2::bufread::MultiGzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(file))
    }
}

pub fn read_line<'a>(
    input: &mut dyn BufRead,
    buffer: &'a mut Vec<u8>,
    path: &str,
) -> CoreResult<Option<&'a [u8]>> {
    buffer.clear();
    let len = input.read_until(b'\n', buffer).map_err(|err| {
        if path_name(path).ends_with(".gz") && err.kind() == std::io::ErrorKind::InvalidInput {
            CoreError::malformed(path, format!("gzip decode failed: {err}"))
        } else {
            read_error(path, "could not read text stream", err)
        }
    })?;
    if len == 0 {
        return Ok(None);
    }
    let line = buffer.strip_suffix(b"\n").unwrap_or(buffer);
    Ok(Some(line.strip_suffix(b"\r").unwrap_or(line)))
}

fn is_auxiliary_zip_entry(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with('/') || lower.starts_with("__macosx/") || lower.ends_with(".ds_store") {
        return true;
    }
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    base.starts_with("._")
        || base.starts_with("readme")
        || base.starts_with("license")
        || base.starts_with("citation")
        || base.ends_with(".pdf")
        || base.ends_with(".doc")
        || base.ends_with(".html")
}

pub fn read_decompressed_bytes(path: &str) -> CoreResult<Vec<u8>> {
    if path.ends_with(".gz") {
        let file = fs::File::open(path).map_err(|e| CoreError::io(path, e))?;
        let mut decoder = flate2::bufread::MultiGzDecoder::new(BufReader::new(file));
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|e| CoreError::malformed(path, format!("gzip decode failed: {e}")))?;
        Ok(out)
    } else if path.ends_with(".zip") {
        let file = fs::File::open(path).map_err(|e| CoreError::io(path, e))?;
        let mut archive = zip::ZipArchive::new(file)
            .map_err(|e| CoreError::malformed(path, format!("zip open failed: {e}")))?;
        if archive.is_empty() {
            return Err(CoreError::malformed(path, "empty zip archive"));
        }

        // Collect non-directory data entries (preferring non-auxiliary data files)
        let mut candidate_indices = Vec::new();
        let mut fallback_indices = Vec::new();
        for idx in 0..archive.len() {
            let entry = archive
                .by_index(idx)
                .map_err(|e| CoreError::malformed(path, format!("zip entry error: {e}")))?;
            if entry.is_dir() || entry.size() == 0 {
                continue;
            }
            let ename = entry
                .name()
                .map_err(|e| CoreError::malformed(path, format!("zip entry name: {e}")))?;
            if is_auxiliary_zip_entry(&ename) {
                fallback_indices.push(idx);
            } else {
                candidate_indices.push(idx);
            }
        }
        let chosen = if !candidate_indices.is_empty() {
            candidate_indices
        } else {
            fallback_indices
        };
        if chosen.is_empty() {
            return Err(CoreError::malformed(
                path,
                "zip archive contains no non-empty data entries",
            ));
        }

        let mut combined = Vec::new();
        let mut first_header_line: Option<Vec<u8>> = None;
        for (part_i, idx) in chosen.into_iter().enumerate() {
            let mut entry = archive
                .by_index(idx)
                .map_err(|e| CoreError::malformed(path, format!("zip entry error: {e}")))?;
            let mut member_bytes = Vec::new();
            entry
                .read_to_end(&mut member_bytes)
                .map_err(|e| CoreError::malformed(path, format!("zip read error: {e}")))?;

            if part_i == 0 {
                if let Some(nl_pos) = member_bytes.iter().position(|&b| b == b'\n') {
                    let hdr = member_bytes[..nl_pos]
                        .strip_suffix(b"\r")
                        .unwrap_or(&member_bytes[..nl_pos]);
                    if !hdr.starts_with(b"#") {
                        first_header_line = Some(hdr.to_vec());
                    }
                }
                combined.extend_from_slice(&member_bytes);
            } else {
                if !combined.is_empty() && !combined.ends_with(b"\n") {
                    combined.push(b'\n');
                }
                // Strip duplicate CSV header line when concatenating multi-part CSV archives
                let slice_to_add = if let Some(ref hdr) = first_header_line {
                    if let Some(nl_pos) = member_bytes.iter().position(|&b| b == b'\n') {
                        let cand = member_bytes[..nl_pos]
                            .strip_suffix(b"\r")
                            .unwrap_or(&member_bytes[..nl_pos]);
                        if cand == hdr.as_slice() {
                            &member_bytes[nl_pos + 1..]
                        } else {
                            &member_bytes[..]
                        }
                    } else {
                        &member_bytes[..]
                    }
                } else {
                    &member_bytes[..]
                };
                combined.extend_from_slice(slice_to_add);
            }
        }
        Ok(combined)
    } else {
        fs::read(path).map_err(|e| CoreError::io(path, e))
    }
}

/// Split raw bytes on `\n` without `from_utf8_lossy` 3-byte `U+FFFD` column shifts.
pub fn split_byte_lines(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    bytes
        .split(|&b| b == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
}

/// Byte-safe fixed-width column slice immune to non-ASCII characters elsewhere on the line.
#[inline]
pub fn slice_bytes_trimmed(line: &[u8], start: usize, end: usize) -> &str {
    if start >= line.len() {
        return "";
    }
    let hi = end.min(line.len());
    let sub = &line[start..hi];
    let s = sub
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(sub.len());
    let e = sub
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(s, |p| p + 1);
    std::str::from_utf8(&sub[s..e]).unwrap_or("")
}

#[inline]
pub fn slice_trimmed(line: &str, start: usize, end: usize) -> &str {
    slice_bytes_trimmed(line.as_bytes(), start, end)
}

/// Execute `parse_one` across `files`, honoring opt-in `tolerate_input` (Constitution C-4.1 & C-4.2).
pub fn collect_with_tolerance<T, F>(
    files: &[String],
    tolerate_input: bool,
    mut parse_one: F,
) -> CoreResult<(Vec<T>, Vec<SkippedInput>)>
where
    F: FnMut(&str) -> CoreResult<T>,
{
    if files.is_empty() {
        return Err(CoreError::InvalidArgument(
            "files list must not be empty".into(),
        ));
    }
    let mut items = Vec::with_capacity(files.len());
    let mut skipped = Vec::new();
    let mut first_err: Option<CoreError> = None;

    for path in files {
        match parse_one(path) {
            Ok(v) => items.push(v),
            Err(e) => {
                if !tolerate_input {
                    return Err(e);
                }
                let sk = e.into_skipped();
                if first_err.is_none() {
                    first_err = Some(CoreError::malformed(sk.path.clone(), sk.reason.clone()));
                }
                skipped.push(sk);
            }
        }
    }

    if items.is_empty() {
        return Err(first_err.unwrap_or_else(|| {
            CoreError::malformed(files[0].clone(), "no valid inputs could be loaded")
        }));
    }
    Ok((items, skipped))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_non_ascii_fixed_width_byte_slicing_never_panics_or_shifts() {
        let mut raw = vec![b'A', 0xFF, 0xB0, b' ', b' ', b' ', b' ', b' ', b' ', b' '];
        raw.extend_from_slice(b" +235 trailing");
        assert_eq!(slice_bytes_trimmed(&raw, 10, 15), "+235");
        assert_eq!(slice_bytes_trimmed(&raw, 1, 3), "");
    }
}
