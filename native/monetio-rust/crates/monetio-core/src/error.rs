use thiserror::Error;

#[derive(Debug, Clone)]
pub struct SkippedInput {
    pub path: String,
    pub reason: String,
}

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("malformed input ({path}): {message}")]
    MalformedInput { path: String, message: String },

    #[error("I/O error ({path}): {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

impl CoreError {
    pub fn malformed(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::MalformedInput {
            path: path.into(),
            message: message.into(),
        }
    }

    pub fn io(path: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    pub fn into_skipped(self) -> SkippedInput {
        match self {
            Self::MalformedInput { path, message } => SkippedInput {
                path,
                reason: message,
            },
            Self::Io { path, source } => SkippedInput {
                path,
                reason: source.to_string(),
            },
            Self::InvalidArgument(msg) => SkippedInput {
                path: "<argument>".into(),
                reason: msg,
            },
        }
    }
}

pub type CoreResult<T> = Result<T, CoreError>;
