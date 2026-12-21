use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

use crate::{CoreError, CoreResult};

pub trait Input: Read + Seek {}
impl<T: Read + Seek> Input for T {}

pub type OpenInput<'a> = dyn Fn(&str) -> io::Result<Box<dyn Input>> + 'a;

pub fn open_local(path: &str) -> io::Result<Box<dyn Input>> {
    Ok(Box::new(File::open(path)?))
}

pub fn open_sized(path: &str, open: &OpenInput<'_>) -> CoreResult<(Box<dyn Input>, u64)> {
    let result = || {
        let mut input = open(path)?;
        let size = input.seek(SeekFrom::End(0))?;
        input.rewind()?;
        Ok((input, size))
    };
    result().map_err(|err| CoreError::io(path, err))
}

pub fn read_error(path: &str, context: &str, error: io::Error) -> CoreError {
    match error.kind() {
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => {
            CoreError::malformed(path, format!("{context}: {error}"))
        }
        _ => CoreError::io(path, error),
    }
}

/// Ignore URL query strings when recognizing filenames and compression suffixes.
pub fn path_name(path: &str) -> &str {
    if path.contains("://") {
        path.split(['?', '#']).next().unwrap_or(path)
    } else {
        path
    }
}

pub fn has_extension(path: &str, extension: &str) -> bool {
    path_name(path)
        .rsplit_once('.')
        .is_some_and(|(_, suffix)| suffix.eq_ignore_ascii_case(extension))
}
