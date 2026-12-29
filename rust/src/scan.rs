//! The bucket scan: rows of Arrow batches to per-bucket counts and sums, on several threads.
//!
//! The result equals that of `_SideSQL.scan_sql` ("portable") for the same rows: the first 64
//! bits of the md5 of the row's canonical text, as a signed integer, summed per bucket. The
//! database on the other side computes the same sums in SQL.

use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Condvar, Mutex, MutexGuard};

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, BooleanArray, PrimitiveArray, RecordBatch};
use arrow_schema::{DataType, Schema, TimeUnit};
use md5::{Digest, Md5};

use crate::text;

/// How a column is turned into text. The names are the ones `lakesift.engine.rustcore` sends.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Form {
    /// Integers and decimals, exact.
    Exact,
    /// A double.
    Float,
    /// An integer or decimal compared with a double, or with a 32-bit float.
    ExactAsFloat {
        single: bool,
    },
    Bool,
    /// Already canonical text without quotes.
    Raw,
    Text,
    Blob,
    /// Days or a time since the epoch, times ten to the power of `zeros`.
    Count {
        zeros: usize,
    },
}

pub struct Plan {
    pub forms: Vec<Form>,
    /// The first `keys` columns are the key.
    pub keys: usize,
    /// The key is one integer, bucketed by arithmetic instead of md5.
    pub int_key: bool,
    pub buckets: u32,
    /// Text and binary values enter the row text as their md5.
    pub digest: bool,
    pub distinct: bool,
}

#[derive(Clone, Copy, Default)]
pub struct Bucket {
    pub rows: i64,
    pub sum: i128,
    pub null_keys: i64,
}

pub struct Outcome {
    pub buckets: Vec<Bucket>,
    /// Rows beyond the first of their key (0 when not asked for).
    pub duplicates: i64,
}

type Failure = String;

impl Form {
    pub fn parse(name: &str) -> Option<Form> {
        Some(match name {
            "exact" => Form::Exact,
            "float" => Form::Float,
            "exact_as_float64" => Form::ExactAsFloat { single: false },
            "exact_as_float32" => Form::ExactAsFloat { single: true },
            "bool" => Form::Bool,
            "raw" => Form::Raw,
            "text" => Form::Text,
            "blob" => Form::Blob,
            "count" => Form::Count { zeros: 0 },
            "count_e3" => Form::Count { zeros: 3 },
            "count_e6" => Form::Count { zeros: 6 },
            "count_e9" => Form::Count { zeros: 9 },
            _ => return None,
        })
    }

    fn accepts(self, t: &DataType) -> bool {
        use DataType::*;
        match self {
            Form::Exact | Form::ExactAsFloat { .. } => {
                matches!(t, Int64) || matches!(t, Decimal128(_, s) if (0..=38).contains(s))
            }
            Form::Float => matches!(t, Float64),
            Form::Bool => matches!(t, Boolean),
            Form::Raw | Form::Text => matches!(t, Utf8 | LargeUtf8 | Utf8View),
            Form::Blob => matches!(t, Binary | LargeBinary | BinaryView),
            Form::Count { .. } => matches!(
                t,
                Date32 | Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            ),
        }
    }
}

/// Why the batches of `schema` cannot be read by `plan`, if so. Checked before the first batch.
pub fn unsupported(plan: &Plan, schema: &Schema) -> Option<String> {
    let types: Vec<_> = schema.fields().iter().map(|f| f.data_type()).collect();
    if types.len() != plan.forms.len() || plan.keys == 0 || plan.keys > types.len() {
        return Some(format!(
            "{} columns for {} forms",
            types.len(),
            plan.forms.len()
        ));
    }
    if plan.int_key && (plan.keys != 1 || *types[0] != DataType::Int64) {
        return Some(format!("an integer key of type {}", types[0]));
    }
    let bad = types.iter().zip(&plan.forms).find(|(t, f)| !f.accepts(t));
    bad.map(|(t, f)| format!("{t} as {f:?}"))
}

/// One column of a batch, with its type resolved.
enum Column<'a> {
    Int(&'a PrimitiveArray<Int64Type>),
    Decimal(&'a PrimitiveArray<Decimal128Type>, u32),
    Float(&'a PrimitiveArray<Float64Type>),
    Bool(&'a BooleanArray),
    Date(&'a PrimitiveArray<Date32Type>),
    Micros(&'a PrimitiveArray<TimestampMicrosecondType>),
    Nanos(&'a PrimitiveArray<TimestampNanosecondType>),
    Bytes(Bytes<'a>),
}

enum Bytes<'a> {
    Utf8(&'a arrow_array::StringArray),
    LargeUtf8(&'a arrow_array::LargeStringArray),
    Utf8View(&'a arrow_array::StringViewArray),
    Binary(&'a arrow_array::BinaryArray),
    LargeBinary(&'a arrow_array::LargeBinaryArray),
    BinaryView(&'a arrow_array::BinaryViewArray),
}

impl<'a> Bytes<'a> {
    fn value(&self, i: usize) -> &'a [u8] {
        match self {
            Bytes::Utf8(a) => a.value(i).as_bytes(),
            Bytes::LargeUtf8(a) => a.value(i).as_bytes(),
            Bytes::Utf8View(a) => a.value(i).as_bytes(),
            Bytes::Binary(a) => a.value(i),
            Bytes::LargeBinary(a) => a.value(i),
            Bytes::BinaryView(a) => a.value(i),
        }
    }
}

fn resolve(a: &dyn Array) -> Result<Column<'_>, Failure> {
    use DataType::*;
    Ok(match a.data_type() {
        Int64 => Column::Int(a.as_primitive()),
        Decimal128(_, s) if (0..=38).contains(s) => Column::Decimal(a.as_primitive(), *s as u32),
        Float64 => Column::Float(a.as_primitive()),
        Boolean => Column::Bool(a.as_boolean()),
        Date32 => Column::Date(a.as_primitive()),
        Timestamp(TimeUnit::Microsecond, _) => Column::Micros(a.as_primitive()),
        Timestamp(TimeUnit::Nanosecond, _) => Column::Nanos(a.as_primitive()),
        Utf8 => Column::Bytes(Bytes::Utf8(a.as_string())),
        LargeUtf8 => Column::Bytes(Bytes::LargeUtf8(a.as_string())),
        Utf8View => Column::Bytes(Bytes::Utf8View(a.as_string_view())),
        Binary => Column::Bytes(Bytes::Binary(a.as_binary())),
        LargeBinary => Column::Bytes(Bytes::LargeBinary(a.as_binary())),
        BinaryView => Column::Bytes(Bytes::BinaryView(a.as_binary_view())),
        t => return Err(format!("unexpected type {t}")),
    })
}

/// DuckDB's infinite dates and timestamps are the largest value and its negative.
fn count(out: &mut Vec<u8>, v: i64, infinity: i64, scale: i64, zeros: usize) {
    if v == infinity {
        out.extend_from_slice(b"infinity");
    } else if v == -infinity {
        out.extend_from_slice(b"-infinity");
    } else {
        text::integer_times_ten(out, v as i128 * scale as i128, zeros);
    }
}

struct Field<'a> {
    form: Form,
    column: Column<'a>,
    array: &'a dyn Array,
}

impl Field<'_> {
    /// `Dialect.field`: the canonical text in single quotes, or `N`.
    fn append(&self, out: &mut Vec<u8>, i: usize, digest: bool) -> Result<(), Failure> {
        if self.array.is_null(i) {
            out.push(b'N');
            return Ok(());
        }
        out.push(b'\'');
        match (&self.column, self.form) {
            (Column::Int(a), Form::Exact) => text::integer(out, a.value(i) as i128),
            (Column::Decimal(a, s), Form::Exact) => text::decimal(out, a.value(i), *s),
            (Column::Int(a), Form::ExactAsFloat { single }) => {
                text::exact_as_float(out, a.value(i) as i128, 0, single)
            }
            (Column::Decimal(a, s), Form::ExactAsFloat { single }) => {
                text::exact_as_float(out, a.value(i), *s, single)
            }
            (Column::Float(a), Form::Float) => text::float(out, a.value(i)),
            (Column::Bool(a), Form::Bool) => out.push(if a.value(i) { b't' } else { b'f' }),
            (Column::Bytes(a), Form::Raw) => out.extend_from_slice(a.value(i)),
            (Column::Bytes(a), Form::Text) if digest => text::hex(out, &Md5::digest(a.value(i))),
            (Column::Bytes(a), Form::Text) => text::quoted(out, a.value(i)),
            (Column::Bytes(a), Form::Blob) if digest => {
                let mut hex = Vec::new();
                text::hex(&mut hex, a.value(i));
                text::hex(out, &Md5::digest(&hex));
            }
            (Column::Bytes(a), Form::Blob) => text::hex(out, a.value(i)),
            // a date alone counts days; against a timestamp (zeros > 0) seconds, then zeros
            (Column::Date(a), Form::Count { zeros }) => {
                let scale = if zeros == 0 { 1 } else { 86_400 };
                count(out, a.value(i) as i64, i32::MAX as i64, scale, zeros)
            }
            (Column::Micros(a), Form::Count { zeros }) => {
                count(out, a.value(i), i64::MAX, 1, zeros)
            }
            (Column::Nanos(a), Form::Count { zeros }) => count(out, a.value(i), i64::MAX, 1, zeros),
            (_, form) => return Err(format!("{} as {form:?}", self.array.data_type())),
        }
        out.push(b'\'');
        Ok(())
    }
}

/// `int_key_bucket` in `lakesift.engine.bucket`.
fn int_bucket(k: i64, buckets: u32) -> u32 {
    const P: i64 = 2_147_483_647;
    const MULT: i64 = 1_103_515_245;
    ((k.rem_euclid(P) * MULT) % P % buckets as i64) as u32
}

const PARTS: usize = 64;

struct Partial {
    buckets: Vec<Bucket>,
    keys: Vec<Vec<u64>>, // by the key's low bits, so parts can be checked one by one
    null_int_keys: i64,
}

impl Partial {
    fn new(plan: &Plan) -> Partial {
        Partial {
            buckets: vec![Bucket::default(); plan.buckets as usize],
            keys: vec![Vec::new(); if plan.distinct { PARTS } else { 0 }],
            null_int_keys: 0,
        }
    }

    fn add(&mut self, plan: &Plan, batch: &RecordBatch) -> Result<(), Failure> {
        let mut fields = Vec::with_capacity(plan.forms.len());
        for (array, form) in batch.columns().iter().zip(&plan.forms) {
            fields.push(Field {
                form: *form,
                column: resolve(array)?,
                array,
            });
        }
        if fields.len() != plan.forms.len() {
            return Err("a batch with missing columns".into());
        }
        let ints = match &fields[0].column {
            Column::Int(a) if plan.int_key => Some(*a),
            _ if plan.int_key => return Err("the key is not an integer".into()),
            _ => None,
        };
        let mut row = Vec::with_capacity(256);
        for i in 0..batch.num_rows() {
            row.clear();
            let null_key = fields[..plan.keys].iter().any(|f| f.array.is_null(i));
            let mut key_end = 0;
            for (j, f) in fields.iter().enumerate() {
                if j > 0 {
                    row.push(b',');
                }
                f.append(&mut row, i, plan.digest)?;
                if j + 1 == plan.keys {
                    key_end = row.len();
                }
            }
            let (bucket, key_id) = match ints {
                Some(_) if null_key => (0, None),
                Some(a) => (
                    int_bucket(a.value(i), plan.buckets),
                    Some(a.value(i) as u64),
                ),
                None => {
                    let d = Md5::digest(&row[..key_end]);
                    let word = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
                    let id = u64::from_be_bytes(d[8..16].try_into().expect("8 bytes"));
                    (word % plan.buckets, Some(id))
                }
            };
            let d = Md5::digest(&row);
            let hash = i64::from_be_bytes(d[..8].try_into().expect("8 bytes"));
            let b = &mut self.buckets[bucket as usize];
            b.rows += 1;
            b.sum += hash as i128;
            b.null_keys += null_key as i64;
            if plan.distinct {
                match key_id {
                    Some(id) => self.keys[id as usize % PARTS].push(id),
                    None => self.null_int_keys += 1,
                }
            }
        }
        Ok(())
    }
}

/// Batches waiting for a worker. Holds at most `budget` bytes, counting those being worked on,
/// except that one batch is always let through.
struct Queue {
    state: Mutex<State>,
    changed: Condvar,
    budget: usize,
}

#[derive(Default)]
struct State {
    waiting: VecDeque<(RecordBatch, usize)>,
    bytes: usize,
    closed: bool,
    failure: Option<Failure>,
}

impl Queue {
    // A panic never happens while the lock is held, but if it did the state is still whole.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait<'a>(&self, g: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.changed.wait(g).unwrap_or_else(|e| e.into_inner())
    }

    /// False when a worker has failed: no more batches are wanted.
    fn push(&self, batch: RecordBatch) -> bool {
        let size = batch.get_array_memory_size();
        let mut s = self.lock();
        while s.failure.is_none() && s.bytes > 0 && s.bytes + size > self.budget {
            s = self.wait(s);
        }
        if s.failure.is_some() {
            return false;
        }
        s.bytes += size;
        s.waiting.push_back((batch, size));
        drop(s);
        self.changed.notify_all();
        true
    }

    fn pop(&self) -> Option<(RecordBatch, usize)> {
        let mut s = self.lock();
        loop {
            if s.failure.is_some() {
                return None;
            }
            if let Some(b) = s.waiting.pop_front() {
                return Some(b);
            }
            if s.closed {
                return None;
            }
            s = self.wait(s);
        }
    }

    fn done(&self, size: usize) {
        self.lock().bytes -= size;
        self.changed.notify_all();
    }

    fn close(&self, failure: Option<Failure>) {
        let mut s = self.lock();
        s.closed = true;
        if s.failure.is_none() {
            s.failure = failure;
        }
        drop(s);
        self.changed.notify_all();
    }
}

fn panic_text(p: Box<dyn std::any::Any + Send>) -> Failure {
    let what = p
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    format!("internal error: {what}")
}

/// Scans every batch of `batches`. Any error, or a panic anywhere, is an `Err`; there is no
/// partial result.
pub fn run<I, E>(plan: &Plan, batches: I, threads: usize, budget: usize) -> Result<Outcome, Failure>
where
    I: Iterator<Item = Result<RecordBatch, E>>,
    E: std::fmt::Display,
{
    let queue = Queue {
        state: Mutex::default(),
        changed: Condvar::new(),
        budget,
    };
    let work = || {
        let mut part = Partial::new(plan);
        while let Some((batch, size)) = queue.pop() {
            part.add(plan, &batch)?;
            drop(batch);
            queue.done(size);
        }
        Ok(part)
    };
    let mut rows_read = 0;
    let parts = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads.max(1))
            .map(|_| {
                s.spawn(|| {
                    let r =
                        catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|p| Err(panic_text(p)));
                    if let Err(e) = &r {
                        queue.close(Some(e.clone()));
                    }
                    r
                })
            })
            .collect();
        let read = catch_unwind(AssertUnwindSafe(|| {
            for batch in batches {
                let batch = batch.map_err(|e| e.to_string())?;
                rows_read += batch.num_rows() as i64;
                if !queue.push(batch) {
                    break;
                }
            }
            Ok(())
        }))
        .unwrap_or_else(|p| Err(panic_text(p)));
        queue.close(read.err());
        let parts: Vec<_> = workers
            .into_iter()
            .map(|w| w.join().unwrap_or_else(|p| Err(panic_text(p))))
            .collect();
        match queue.lock().failure.take() {
            Some(e) => Err(e),
            None => parts.into_iter().collect::<Result<Vec<Partial>, Failure>>(),
        }
    })?;
    let out = merge(plan, parts, threads);
    let counted = out.buckets.iter().map(|b| b.rows).sum::<i64>();
    if counted != rows_read {
        return Err(format!("read {rows_read} rows but counted {counted}"));
    }
    Ok(out)
}

fn merge(plan: &Plan, mut parts: Vec<Partial>, threads: usize) -> Outcome {
    let mut buckets = vec![Bucket::default(); plan.buckets as usize];
    for p in &parts {
        for (b, x) in buckets.iter_mut().zip(&p.buckets) {
            b.rows += x.rows;
            b.sum += x.sum;
            b.null_keys += x.null_keys;
        }
    }
    let mut duplicates = 0;
    if plan.distinct {
        // All NULL keys count as one key, as in SQL's count(DISTINCT) over the key text.
        duplicates += (parts.iter().map(|p| p.null_int_keys).sum::<i64>() - 1).max(0);
        let mut groups: Vec<Vec<Vec<u64>>> = (0..PARTS)
            .map(|k| {
                parts
                    .iter_mut()
                    .map(|p| std::mem::take(&mut p.keys[k]))
                    .collect()
            })
            .collect();
        let share = PARTS.div_ceil(threads.max(1));
        duplicates += std::thread::scope(|s| {
            let sums: Vec<_> = groups
                .chunks_mut(share)
                .map(|g| s.spawn(move || g.iter_mut().map(repeated).sum::<i64>()))
                .collect();
            sums.into_iter()
                .map(|h| h.join().expect("counting keys"))
                .sum::<i64>()
        });
    }
    Outcome {
        buckets,
        duplicates,
    }
}

fn repeated(group: &mut Vec<Vec<u64>>) -> i64 {
    let mut all = std::mem::take(group).concat();
    let n = all.len();
    all.sort_unstable();
    all.dedup();
    (n - all.len()) as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use std::sync::Arc;

    fn plan(buckets: u32) -> Plan {
        let forms = vec![Form::Exact];
        Plan {
            forms,
            keys: 1,
            int_key: true,
            buckets,
            digest: false,
            distinct: true,
        }
    }

    fn batch(rows: i64) -> Result<RecordBatch, String> {
        let a = Arc::new(Int64Array::from_iter_values(0..rows)) as Arc<dyn Array>;
        Ok(RecordBatch::try_from_iter([("id", a)]).unwrap())
    }

    #[test]
    fn counts_rows_and_duplicates() {
        for threads in [1, 3] {
            for budget in [1, 1 << 20] {
                let out = run(&plan(7), (0..50).map(|_| batch(100)), threads, budget).unwrap();
                assert_eq!(out.buckets.iter().map(|b| b.rows).sum::<i64>(), 5000);
                assert_eq!(out.duplicates, 4900);
            }
        }
    }

    #[test]
    fn a_read_error_is_an_error() {
        let batches = (0..50).map(|i| {
            if i == 40 {
                Err("no more".to_string())
            } else {
                batch(9)
            }
        });
        assert_eq!(run(&plan(7), batches, 3, 1).err().unwrap(), "no more");
    }

    #[test]
    fn a_panic_while_reading_is_an_error() {
        let batches = (0..50).map(|i| {
            if i == 40 {
                panic!("reader broke")
            } else {
                batch(9)
            }
        });
        assert_eq!(
            run(&plan(7), batches, 3, 1).err().unwrap(),
            "internal error: reader broke"
        );
    }

    #[test]
    fn a_panic_in_a_worker_is_an_error_and_does_not_hang() {
        // no bucket at all: the first row divides by zero
        let e = run(&plan(0), (0..50).map(|_| batch(9)), 3, 1)
            .err()
            .unwrap();
        assert!(e.starts_with("internal error: "), "{e}");
    }

    #[test]
    fn a_batch_of_another_type_is_an_error() {
        let a = Arc::new(BooleanArray::from(vec![true])) as Arc<dyn Array>;
        let odd = || Ok::<_, String>(RecordBatch::try_from_iter([("id", a.clone())]).unwrap());
        assert!(run(&plan(7), (0..3).map(|_| odd()), 2, 1).is_err());
    }
}
