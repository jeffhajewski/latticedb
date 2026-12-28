use core::ffi::CStr;
use std::fmt;

use crate::ffi;

/// Structured error code returned by the LatticeDB C ABI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    Generic,
    Io,
    Corruption,
    NotFound,
    AlreadyExists,
    InvalidArg,
    TxnAborted,
    LockTimeout,
    ReadOnly,
    Full,
    VersionMismatch,
    Checksum,
    OutOfMemory,
    Unsupported,
    ValueTooLarge,
    DatabaseLocked,
    HasRelationships,
    ConfigMismatch,
    NeedsNewerWriter,
    Unknown(i32),
}

impl ErrorCode {
    /// Convert a raw `lattice_error` integer code into [`ErrorCode`].
    pub fn from_raw(code: i32) -> Self {
        match code {
            ffi::LATTICE_ERROR => Self::Generic,
            ffi::LATTICE_ERROR_IO => Self::Io,
            ffi::LATTICE_ERROR_CORRUPTION => Self::Corruption,
            ffi::LATTICE_ERROR_NOT_FOUND => Self::NotFound,
            ffi::LATTICE_ERROR_ALREADY_EXISTS => Self::AlreadyExists,
            ffi::LATTICE_ERROR_INVALID_ARG => Self::InvalidArg,
            ffi::LATTICE_ERROR_TXN_ABORTED => Self::TxnAborted,
            ffi::LATTICE_ERROR_LOCK_TIMEOUT => Self::LockTimeout,
            ffi::LATTICE_ERROR_READ_ONLY => Self::ReadOnly,
            ffi::LATTICE_ERROR_FULL => Self::Full,
            ffi::LATTICE_ERROR_VERSION_MISMATCH => Self::VersionMismatch,
            ffi::LATTICE_ERROR_CHECKSUM => Self::Checksum,
            ffi::LATTICE_ERROR_OUT_OF_MEMORY => Self::OutOfMemory,
            ffi::LATTICE_ERROR_UNSUPPORTED => Self::Unsupported,
            ffi::LATTICE_ERROR_VALUE_TOO_LARGE => Self::ValueTooLarge,
            ffi::LATTICE_ERROR_DATABASE_LOCKED => Self::DatabaseLocked,
            ffi::LATTICE_ERROR_HAS_RELATIONSHIPS => Self::HasRelationships,
            ffi::LATTICE_ERROR_CONFIG_MISMATCH => Self::ConfigMismatch,
            ffi::LATTICE_ERROR_NEEDS_NEWER_WRITER => Self::NeedsNewerWriter,
            other => Self::Unknown(other),
        }
    }

    /// Return the raw negative C integer code corresponding to this error.
    pub fn as_raw(self) -> i32 {
        match self {
            Self::Generic => ffi::LATTICE_ERROR,
            Self::Io => ffi::LATTICE_ERROR_IO,
            Self::Corruption => ffi::LATTICE_ERROR_CORRUPTION,
            Self::NotFound => ffi::LATTICE_ERROR_NOT_FOUND,
            Self::AlreadyExists => ffi::LATTICE_ERROR_ALREADY_EXISTS,
            Self::InvalidArg => ffi::LATTICE_ERROR_INVALID_ARG,
            Self::TxnAborted => ffi::LATTICE_ERROR_TXN_ABORTED,
            Self::LockTimeout => ffi::LATTICE_ERROR_LOCK_TIMEOUT,
            Self::ReadOnly => ffi::LATTICE_ERROR_READ_ONLY,
            Self::Full => ffi::LATTICE_ERROR_FULL,
            Self::VersionMismatch => ffi::LATTICE_ERROR_VERSION_MISMATCH,
            Self::Checksum => ffi::LATTICE_ERROR_CHECKSUM,
            Self::OutOfMemory => ffi::LATTICE_ERROR_OUT_OF_MEMORY,
            Self::Unsupported => ffi::LATTICE_ERROR_UNSUPPORTED,
            Self::ValueTooLarge => ffi::LATTICE_ERROR_VALUE_TOO_LARGE,
            Self::DatabaseLocked => ffi::LATTICE_ERROR_DATABASE_LOCKED,
            Self::HasRelationships => ffi::LATTICE_ERROR_HAS_RELATIONSHIPS,
            Self::ConfigMismatch => ffi::LATTICE_ERROR_CONFIG_MISMATCH,
            Self::NeedsNewerWriter => ffi::LATTICE_ERROR_NEEDS_NEWER_WRITER,
            Self::Unknown(raw) => raw,
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Generic => write!(f, "Generic"),
            Self::Io => write!(f, "Io"),
            Self::Corruption => write!(f, "Corruption"),
            Self::NotFound => write!(f, "NotFound"),
            Self::AlreadyExists => write!(f, "AlreadyExists"),
            Self::InvalidArg => write!(f, "InvalidArg"),
            Self::TxnAborted => write!(f, "TxnAborted"),
            Self::LockTimeout => write!(f, "LockTimeout"),
            Self::ReadOnly => write!(f, "ReadOnly"),
            Self::Full => write!(f, "Full"),
            Self::VersionMismatch => write!(f, "VersionMismatch"),
            Self::Checksum => write!(f, "Checksum"),
            Self::OutOfMemory => write!(f, "OutOfMemory"),
            Self::Unsupported => write!(f, "Unsupported"),
            Self::ValueTooLarge => write!(f, "ValueTooLarge"),
            Self::DatabaseLocked => write!(f, "DatabaseLocked"),
            Self::HasRelationships => write!(f, "HasRelationships"),
            Self::ConfigMismatch => write!(f, "ConfigMismatch"),
            Self::NeedsNewerWriter => write!(f, "NeedsNewerWriter"),
            Self::Unknown(code) => write!(f, "Unknown({code})"),
        }
    }
}

/// Stage of the Cypher query pipeline that reported a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryStage {
    None,
    Parse,
    Semantic,
    Plan,
    Execution,
}

impl QueryStage {
    pub(crate) fn from_raw(stage: i32) -> Self {
        match stage {
            ffi::LATTICE_QUERY_STAGE_PARSE => Self::Parse,
            ffi::LATTICE_QUERY_STAGE_SEMANTIC => Self::Semantic,
            ffi::LATTICE_QUERY_STAGE_PLAN => Self::Plan,
            ffi::LATTICE_QUERY_STAGE_EXECUTION => Self::Execution,
            _ => Self::None,
        }
    }
}

impl fmt::Display for QueryStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, "none"),
            Self::Parse => write!(f, "parse"),
            Self::Semantic => write!(f, "semantic"),
            Self::Plan => write!(f, "plan"),
            Self::Execution => write!(f, "execution"),
        }
    }
}

/// 1-based line, column, and token span length of a Cypher query diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorLocation {
    pub line: u32,
    pub column: u32,
    pub length: u32,
}

impl fmt::Display for ErrorLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}, column {}", self.line, self.column)
    }
}

/// Error returned by LatticeDB operations, including optional Cypher query diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatticeError {
    pub code: ErrorCode,
    pub message: String,
    pub query_stage: Option<QueryStage>,
    pub diagnostic_code: Option<String>,
    pub location: Option<ErrorLocation>,
}

/// Convenience `Result` alias for LatticeDB operations.
pub type Result<T> = std::result::Result<T, LatticeError>;

impl LatticeError {
    /// Construct an error with a custom message and [`ErrorCode`].
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            query_stage: None,
            diagnostic_code: None,
            location: None,
        }
    }

    /// Construct an [`ErrorCode::InvalidArg`] error (e.g. interior NUL byte in a string).
    pub fn invalid_arg(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidArg, message)
    }

    pub(crate) fn from_code(raw: ffi::lattice_error) -> Self {
        let msg = unsafe {
            let ptr = ffi::lattice_error_message(raw);
            if ptr.is_null() {
                format!("LatticeDB error ({raw})")
            } else {
                CStr::from_ptr(ptr).to_string_lossy().into_owned()
            }
        };
        Self {
            code: ErrorCode::from_raw(raw),
            message: msg,
            query_stage: None,
            diagnostic_code: None,
            location: None,
        }
    }

    pub(crate) unsafe fn from_query(
        raw: ffi::lattice_error,
        query: *mut ffi::lattice_query,
    ) -> Self {
        let mut base = Self::from_code(raw);
        if query.is_null() {
            return base;
        }
        let stage = QueryStage::from_raw(ffi::lattice_query_last_error_stage(query));
        if stage != QueryStage::None {
            base.query_stage = Some(stage);
        }
        let msg_ptr = ffi::lattice_query_last_error_message(query);
        if !msg_ptr.is_null() {
            let detail = CStr::from_ptr(msg_ptr).to_string_lossy().into_owned();
            if !detail.is_empty() {
                base.message = detail;
            }
        }
        let code_ptr = ffi::lattice_query_last_error_code(query);
        if !code_ptr.is_null() {
            let diag = CStr::from_ptr(code_ptr).to_string_lossy().into_owned();
            if !diag.is_empty() {
                base.diagnostic_code = Some(diag);
            }
        }
        if ffi::lattice_query_last_error_has_location(query) {
            base.location = Some(ErrorLocation {
                line: ffi::lattice_query_last_error_line(query),
                column: ffi::lattice_query_last_error_column(query),
                length: ffi::lattice_query_last_error_length(query),
            });
        }
        base
    }

    pub(crate) unsafe fn from_packed_result(
        raw: ffi::lattice_error,
        packed: *mut ffi::lattice_packed_result,
    ) -> Self {
        let mut base = Self::from_code(raw);
        if packed.is_null() {
            return base;
        }
        let stage = QueryStage::from_raw(ffi::lattice_packed_result_error_stage(packed));
        if stage != QueryStage::None {
            base.query_stage = Some(stage);
        }
        let msg_ptr = ffi::lattice_packed_result_error_message(packed);
        if !msg_ptr.is_null() {
            let detail = CStr::from_ptr(msg_ptr).to_string_lossy().into_owned();
            if !detail.is_empty() {
                base.message = detail;
            }
        }
        let code_ptr = ffi::lattice_packed_result_error_code(packed);
        if !code_ptr.is_null() {
            let diag = CStr::from_ptr(code_ptr).to_string_lossy().into_owned();
            if !diag.is_empty() {
                base.diagnostic_code = Some(diag);
            }
        }
        let mut line = 0u32;
        let mut column = 0u32;
        let mut length = 0u32;
        if ffi::lattice_packed_result_error_has_location(
            packed,
            &mut line,
            &mut column,
            &mut length,
        ) {
            base.location = Some(ErrorLocation {
                line,
                column,
                length,
            });
        }
        base
    }
}

pub(crate) fn check(raw: ffi::lattice_error) -> Result<()> {
    if raw == ffi::LATTICE_OK {
        Ok(())
    } else {
        Err(LatticeError::from_code(raw))
    }
}

impl fmt::Display for LatticeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)?;
        if let Some(stage) = self.query_stage {
            write!(f, " (stage: {stage}")?;
            if let Some(ref diag) = self.diagnostic_code {
                write!(f, ", code: {diag}")?;
            }
            if let Some(loc) = self.location {
                write!(f, ", at {loc}")?;
            }
            write!(f, ")")?;
        } else if let Some(ref diag) = self.diagnostic_code {
            write!(f, " (code: {diag})")?;
        }
        Ok(())
    }
}

impl std::error::Error for LatticeError {}
