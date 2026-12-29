//! `lakesift._rust`: row fingerprints of files, computed from Arrow batches.
//!
//! Optional. `lakesift.engine.rustcore` decides when to use it; without it DuckDB computes the
//! same numbers in SQL.

mod scan;
mod text;

use std::panic::{catch_unwind, AssertUnwindSafe};

use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::RecordBatchReader;
use arrow_pyarrow::FromPyArrow;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

pyo3::create_exception!(
    _rust,
    Unsupported,
    PyValueError,
    "The batches have a type this module does not read."
);

type Row = (u32, i64, i128, i64);

/// Bucket-scan `reader` (a pyarrow RecordBatchReader). Returns the non-empty buckets as
/// (bucket, rows, sum of the row hashes, rows with a NULL key) and the number of duplicate keys.
///
/// Raises Unsupported before reading anything when a column's type and form do not go together,
/// RuntimeError when anything fails later.
#[pyfunction]
#[pyo3(signature = (reader, forms, *, keys, int_key, buckets, digest, distinct, threads, budget))]
#[allow(clippy::too_many_arguments)]
fn scan_md5(
    py: Python<'_>,
    reader: &Bound<'_, PyAny>,
    forms: Vec<String>,
    keys: usize,
    int_key: bool,
    buckets: u32,
    digest: bool,
    distinct: bool,
    threads: usize,
    budget: usize,
) -> PyResult<(Vec<Row>, i64)> {
    if buckets == 0 {
        return Err(PyValueError::new_err("buckets must be positive"));
    }
    let forms = forms
        .iter()
        .map(|f| scan::Form::parse(f).ok_or_else(|| Unsupported::new_err(format!("form {f}"))))
        .collect::<PyResult<Vec<_>>>()?;
    let plan = scan::Plan {
        forms,
        keys,
        int_key,
        buckets,
        digest,
        distinct,
    };
    let reader = RecordBatchStreamReader::from_pyarrow_bound(reader)?;
    if let Some(why) = scan::unsupported(&plan, &reader.schema()) {
        return Err(Unsupported::new_err(why));
    }
    let out = py
        .detach(|| {
            catch_unwind(AssertUnwindSafe(|| {
                scan::run(&plan, reader, threads, budget)
            }))
            .unwrap_or_else(|_| Err("internal error".into()))
        })
        .map_err(PyRuntimeError::new_err)?;
    let rows = out.buckets.iter().enumerate().filter(|(_, b)| b.rows > 0);
    let rows = rows
        .map(|(i, b)| (i as u32, b.rows, b.sum, b.null_keys))
        .collect();
    Ok((rows, out.duplicates))
}

#[pymodule]
fn _rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // See REVISION in lakesift/engine/rustcore.py.
    m.add("REVISION", 1)?;
    m.add("Unsupported", m.py().get_type::<Unsupported>())?;
    m.add_function(wrap_pyfunction!(scan_md5, m)?)?;
    Ok(())
}
