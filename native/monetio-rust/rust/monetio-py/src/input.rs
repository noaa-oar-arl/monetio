use std::io::{self, Read, Seek, SeekFrom};

use monetio_core::input::{open_local, Input};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// Python owns transport and credentials. Rust only borrows bounded byte buffers.
struct PythonInput(Py<PyAny>);

impl Read for PythonInput {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        Python::attach(|py| -> PyResult<usize> {
            let data = self.0.call_method1(py, "read", (buffer.len(),))?;
            let bytes = data.bind(py).cast::<PyBytes>()?.as_bytes();
            let destination = buffer.get_mut(..bytes.len()).ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err("input returned more bytes than requested")
            })?;
            destination.copy_from_slice(bytes);
            Ok(bytes.len())
        })
        .map_err(io::Error::other)
    }
}

impl Seek for PythonInput {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let (offset, whence) = match position {
            SeekFrom::Start(offset) => (
                i64::try_from(offset)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?,
                0,
            ),
            SeekFrom::Current(offset) => (offset, 1),
            SeekFrom::End(offset) => (offset, 2),
        };
        Python::attach(|py| {
            self.0
                .call_method1(py, "seek", (offset, whence))?
                .extract(py)
        })
        .map_err(io::Error::other)
    }
}

impl Drop for PythonInput {
    fn drop(&mut self) {
        Python::attach(|py| {
            let _ = self.0.call_method0(py, "close");
        });
    }
}

pub fn open(path: &str, opener: Option<&Py<PyAny>>) -> io::Result<Box<dyn Input>> {
    if let Some(opener) = opener.filter(|_| path.contains("://")) {
        let file = Python::attach(|py| opener.call1(py, (path,))).map_err(io::Error::other)?;
        Ok(Box::new(PythonInput(file)))
    } else {
        open_local(path)
    }
}
