//! Built-in deterministic hash embeddings, local GGUF neural embeddings, and
//! local GGUF cross-encoder reranking powered directly by `liblattice`.

use core::ffi::{c_char, CStr};
use std::ffi::CString;
use std::slice;

use crate::error::{check, LatticeError, Result};
use crate::ffi;

/// Metadata reported by [`local_embed_info`] for a native GGUF embedding model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbedModelInfo {
    pub dimensions: u32,
    pub backend: String,
    pub path: String,
}

/// Generate a deterministic built-in hash embedding of `dimensions` (no external model needed).
pub fn hash_embed(text: &str, dimensions: u16) -> Result<Vec<f32>> {
    let mut vec_ptr: *mut f32 = core::ptr::null_mut();
    let mut dims_out: u32 = 0;
    let ptr = if text.is_empty() {
        core::ptr::null()
    } else {
        text.as_ptr() as *const c_char
    };
    let rc = unsafe {
        ffi::lattice_hash_embed(ptr, text.len(), dimensions, &mut vec_ptr, &mut dims_out)
    };
    check(rc)?;
    if vec_ptr.is_null() {
        return Ok(Vec::new());
    }
    let out = unsafe { slice::from_raw_parts(vec_ptr, dims_out as usize).to_vec() };
    unsafe {
        ffi::lattice_hash_embed_free(vec_ptr, dims_out);
    }
    Ok(out)
}

/// Generate a neural embedding locally using LatticeDB's built-in GGUF BERT engine
/// (Apple Accelerate AMX, Apple Metal GPU, or cross-platform SIMD).
///
/// Pass `None` for `model` to use `$LATTICE_EMBED_MODEL` or the `"bge-small"` preset.
pub fn local_embed(text: &str, model: Option<&str>) -> Result<Vec<f32>> {
    let model_c = match model {
        Some(m) => Some(
            CString::new(m)
                .map_err(|_| LatticeError::invalid_arg("model name contains interior NUL byte"))?,
        ),
        None => None,
    };
    let model_ptr = model_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr());
    let text_ptr = if text.is_empty() {
        core::ptr::null()
    } else {
        text.as_ptr() as *const c_char
    };

    let mut vec_ptr: *mut f32 = core::ptr::null_mut();
    let mut dims_out: u32 = 0;
    let rc = unsafe {
        ffi::lattice_local_embed(text_ptr, text.len(), model_ptr, &mut vec_ptr, &mut dims_out)
    };
    check(rc)?;
    if vec_ptr.is_null() {
        return Ok(Vec::new());
    }
    let out = unsafe { slice::from_raw_parts(vec_ptr, dims_out as usize).to_vec() };
    unsafe {
        ffi::lattice_hash_embed_free(vec_ptr, dims_out);
    }
    Ok(out)
}

/// Embed a batch of UTF-8 strings in a single native GGUF forward pass.
pub fn local_embed_batch(texts: &[&str], model: Option<&str>) -> Result<Vec<Vec<f32>>> {
    if texts.is_empty() {
        return Ok(Vec::new());
    }
    let model_c = match model {
        Some(m) => Some(
            CString::new(m)
                .map_err(|_| LatticeError::invalid_arg("model name contains interior NUL byte"))?,
        ),
        None => None,
    };
    let model_ptr = model_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr());

    let ptrs: Vec<*const c_char> = texts
        .iter()
        .map(|s| {
            if s.is_empty() {
                c"".as_ptr()
            } else {
                s.as_ptr() as *const c_char
            }
        })
        .collect();
    let lens: Vec<usize> = texts.iter().map(|s| s.len()).collect();

    let mut flat_ptr: *mut f32 = core::ptr::null_mut();
    let mut dims_out: u32 = 0;
    let rc = unsafe {
        ffi::lattice_local_embed_batch(
            ptrs.as_ptr(),
            lens.as_ptr(),
            texts.len(),
            model_ptr,
            &mut flat_ptr,
            &mut dims_out,
        )
    };
    check(rc)?;

    let dims = dims_out as usize;
    let total = texts.len().saturating_mul(dims);
    if flat_ptr.is_null() || dims == 0 {
        return Ok(vec![Vec::new(); texts.len()]);
    }
    let flat = unsafe { slice::from_raw_parts(flat_ptr, total) };
    let out: Vec<Vec<f32>> = flat.chunks_exact(dims).map(|row| row.to_vec()).collect();
    unsafe {
        ffi::lattice_hash_embed_free(flat_ptr, total as u32);
    }
    Ok(out)
}

/// Inspect (and optionally pull/cache) a native GGUF embedding model.
pub fn local_embed_info(model: Option<&str>, pull_if_missing: bool) -> Result<EmbedModelInfo> {
    let model_c = match model {
        Some(m) => Some(
            CString::new(m)
                .map_err(|_| LatticeError::invalid_arg("model name contains interior NUL byte"))?,
        ),
        None => None,
    };
    let model_ptr = model_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr());

    let mut dims_out: u32 = 0;
    let mut backend_ptr: *mut c_char = core::ptr::null_mut();
    let mut path_ptr: *mut c_char = core::ptr::null_mut();
    let rc = unsafe {
        ffi::lattice_local_embed_info(
            model_ptr,
            pull_if_missing,
            &mut dims_out,
            &mut backend_ptr,
            &mut path_ptr,
        )
    };
    check(rc)?;

    let backend = unsafe {
        if backend_ptr.is_null() {
            String::new()
        } else {
            let s = CStr::from_ptr(backend_ptr).to_string_lossy().into_owned();
            ffi::lattice_free_string(backend_ptr);
            s
        }
    };
    let path = unsafe {
        if path_ptr.is_null() {
            String::new()
        } else {
            let s = CStr::from_ptr(path_ptr).to_string_lossy().into_owned();
            ffi::lattice_free_string(path_ptr);
            s
        }
    };

    Ok(EmbedModelInfo {
        dimensions: dims_out,
        backend,
        path,
    })
}

/// Score candidate documents against `query` in `[0.0, 1.0]` using LatticeDB's
/// native GGUF cross-encoder sequence-classification engine (or bi-encoder fallback).
pub fn local_rerank(query: &str, docs: &[&str], model: Option<&str>) -> Result<Vec<f32>> {
    if docs.is_empty() {
        return Ok(Vec::new());
    }
    let model_c = match model {
        Some(m) => Some(
            CString::new(m)
                .map_err(|_| LatticeError::invalid_arg("model name contains interior NUL byte"))?,
        ),
        None => None,
    };
    let model_ptr = model_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr());
    let query_ptr = if query.is_empty() {
        c"".as_ptr()
    } else {
        query.as_ptr() as *const c_char
    };
    let doc_ptrs: Vec<*const c_char> = docs
        .iter()
        .map(|d| {
            if d.is_empty() {
                c"".as_ptr()
            } else {
                d.as_ptr() as *const c_char
            }
        })
        .collect();
    let doc_lens: Vec<usize> = docs.iter().map(|d| d.len()).collect();
    let mut scores = vec![0.0f32; docs.len()];

    let rc = unsafe {
        ffi::lattice_local_rerank(
            query_ptr,
            query.len(),
            doc_ptrs.as_ptr(),
            doc_lens.as_ptr(),
            docs.len(),
            model_ptr,
            scores.as_mut_ptr(),
        )
    };
    check(rc)?;
    Ok(scores)
}
