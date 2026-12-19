use std::fmt;
use thiserror::Error;

/// Canonical cross-language error codes defined in `docs/api-reference.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    Fenced,
    NotFound,
    AlreadyExists,
    ReadOnly,
    CorruptChunk,
    UnsupportedVersion,
    Storage,
    InvalidInput,
    Sqlite,
    Internal,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fenced => "ERR_FENCED",
            Self::NotFound => "ERR_NOT_FOUND",
            Self::AlreadyExists => "ERR_ALREADY_EXISTS",
            Self::ReadOnly => "ERR_READ_ONLY",
            Self::CorruptChunk => "ERR_CORRUPT_CHUNK",
            Self::UnsupportedVersion => "ERR_UNSUPPORTED_VERSION",
            Self::Storage => "ERR_STORAGE",
            Self::InvalidInput => "ERR_INVALID_INPUT",
            Self::Sqlite => "ERR_SQLITE",
            Self::Internal => "ERR_INTERNAL",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Unified error type returned by all Bucklite crates.
#[derive(Debug, Error)]
pub enum BuckliteError {
    #[error("{code}: {message}", code = ErrorCode::Fenced)]
    Fenced { message: String },

    #[error("{code}: {message}", code = ErrorCode::NotFound)]
    NotFound { message: String },

    #[error("{code}: {message}", code = ErrorCode::AlreadyExists)]
    AlreadyExists { message: String },

    #[error("{code}: {message}", code = ErrorCode::ReadOnly)]
    ReadOnly { message: String },

    #[error("{code}: {message}", code = ErrorCode::CorruptChunk)]
    CorruptChunk { message: String },

    #[error("{code}: {message}", code = ErrorCode::UnsupportedVersion)]
    UnsupportedVersion { message: String },

    #[error("{code}: {message}", code = ErrorCode::Storage)]
    Storage { message: String },

    #[error("{code}: {message}", code = ErrorCode::InvalidInput)]
    InvalidInput { message: String },

    #[error("{code}: {message}", code = ErrorCode::Sqlite)]
    Sqlite { message: String },

    #[error("{code}: {message}", code = ErrorCode::Internal)]
    Internal { message: String },
}

impl BuckliteError {
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::Fenced { .. } => ErrorCode::Fenced,
            Self::NotFound { .. } => ErrorCode::NotFound,
            Self::AlreadyExists { .. } => ErrorCode::AlreadyExists,
            Self::ReadOnly { .. } => ErrorCode::ReadOnly,
            Self::CorruptChunk { .. } => ErrorCode::CorruptChunk,
            Self::UnsupportedVersion { .. } => ErrorCode::UnsupportedVersion,
            Self::Storage { .. } => ErrorCode::Storage,
            Self::InvalidInput { .. } => ErrorCode::InvalidInput,
            Self::Sqlite { .. } => ErrorCode::Sqlite,
            Self::Internal { .. } => ErrorCode::Internal,
        }
    }

    pub fn fenced(message: impl Into<String>) -> Self {
        Self::Fenced {
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::NotFound {
            message: message.into(),
        }
    }

    pub fn already_exists(message: impl Into<String>) -> Self {
        Self::AlreadyExists {
            message: message.into(),
        }
    }

    pub fn read_only(message: impl Into<String>) -> Self {
        Self::ReadOnly {
            message: message.into(),
        }
    }

    pub fn corrupt_chunk(message: impl Into<String>) -> Self {
        Self::CorruptChunk {
            message: message.into(),
        }
    }

    pub fn unsupported_version(message: impl Into<String>) -> Self {
        Self::UnsupportedVersion {
            message: message.into(),
        }
    }

    pub fn storage(message: impl Into<String>) -> Self {
        Self::Storage {
            message: message.into(),
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::InvalidInput {
            message: message.into(),
        }
    }

    pub fn sqlite(message: impl Into<String>) -> Self {
        Self::Sqlite {
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal {
            message: message.into(),
        }
    }
}

pub type Result<T> = std::result::Result<T, BuckliteError>;
