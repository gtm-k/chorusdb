//! Queries: a small struct, a planner and an executor.
//!
//! A query is `filters` (all must hold), an optional `group_by` column and a
//! list of aggregates. There is no SQL.
//!
//! * [`plan`] validates a query against a manifest and decides which row
//!   groups must be read, skipping every group whose recorded min/max shows
//!   that no row can pass the filters. Planning needs only the manifest — no
//!   chunk is touched — so a client knows exactly which chunks to fetch.
//! * [`execute`] runs a planned query over verified chunks. It processes row
//!   groups in manifest order and returns rows in key order, so two clients on
//!   the same version get bit-identical results.

use std::collections::BTreeMap;

use chorusdb_core::chunk::{self, ChunkError};
use chorusdb_core::manifest::ManifestError;
use chorusdb_core::{range_may_match, CmpOp, Column, ColumnType, Hash, Manifest, Scalar, VerifiedBlob};

/// `column <op> value`.
#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    /// Column name.
    pub column: String,
    /// Comparison.
    pub op: CmpOp,
    /// Constant to compare with; must have the column's type.
    pub value: Scalar,
}

/// Aggregate functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggFn {
    /// Number of matching rows.
    Count,
    /// Sum (numeric columns).
    Sum,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// Mean (numeric columns).
    Avg,
}

/// One aggregate over one column. `Count` needs no column.
#[derive(Clone, Debug, PartialEq)]
pub struct Agg {
    /// The function.
    pub func: AggFn,
    /// The column it is applied to (`None` only for `Count`).
    pub column: Option<String>,
}

/// A query.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Query {
    /// Row filters; a row must pass all of them.
    pub filters: Vec<Filter>,
    /// Optional grouping column (integer or string).
    pub group_by: Option<String>,
    /// Aggregates to compute, at least one.
    pub aggs: Vec<Agg>,
}

impl Query {
    /// An empty query; add parts with the builder methods.
    pub fn new() -> Query {
        Query::default()
    }

    /// Add a filter.
    pub fn filter(mut self, column: &str, op: CmpOp, value: Scalar) -> Query {
        self.filters.push(Filter { column: column.to_string(), op, value });
        self
    }

    /// Group by a column.
    pub fn group_by(mut self, column: &str) -> Query {
        self.group_by = Some(column.to_string());
        self
    }

    /// Add an aggregate over a column.
    pub fn agg(mut self, func: AggFn, column: &str) -> Query {
        self.aggs.push(Agg { func, column: Some(column.to_string()) });
        self
    }

    /// Add `count(*)`.
    pub fn count(mut self) -> Query {
        self.aggs.push(Agg { func: AggFn::Count, column: None });
        self
    }
}

/// Why a query could not be planned or run.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryError {
    /// The query has no aggregates.
    NoAggregates,
    /// A named column is not in the schema.
    UnknownColumn(String),
    /// A filter value's type differs from its column's type.
    FilterType(String),
    /// A filter value is NaN.
    NanFilter,
    /// Sum or Avg over a string column, or a missing column.
    BadAggregate,
    /// Group-by on a float column.
    BadGroupBy,
    /// A chunk the plan needs is not available.
    MissingChunk(Hash),
    /// A chunk failed to decode.
    Chunk(ChunkError),
    /// A chunk disagrees with the manifest.
    Manifest(ManifestError),
    /// An integer sum does not fit in 64 bits.
    SumOverflow,
}

/// One chunk a plan needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkRef {
    /// Row group index.
    pub group: usize,
    /// Column index.
    pub column: usize,
    /// Chunk name.
    pub name: Hash,
    /// Chunk size in bytes.
    pub bytes: u32,
}

/// A validated query bound to one manifest.
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    filters: Vec<(usize, CmpOp, Scalar)>,
    group_by: Option<usize>,
    aggs: Vec<(AggFn, Option<usize>)>,
    /// Columns the query reads, ascending.
    pub columns: Vec<usize>,
    /// Row groups that must be read, ascending.
    pub groups: Vec<usize>,
    /// Number of row groups in the table.
    pub groups_total: usize,
}

impl Plan {
    /// The chunks this plan needs, in the order they will be read.
    pub fn chunks(&self, manifest: &Manifest) -> Vec<ChunkRef> {
        let mut out = Vec::with_capacity(self.groups.len() * self.columns.len());
        for &g in &self.groups {
            for &c in &self.columns {
                if let Some(e) = manifest.entry(g, c) {
                    out.push(ChunkRef { group: g, column: c, name: e.name, bytes: e.bytes });
                }
            }
        }
        out
    }

    /// Number of row groups skipped thanks to min/max.
    pub fn groups_skipped(&self) -> usize {
        self.groups_total - self.groups.len()
    }
}

/// Validate `query` against `manifest` and choose the row groups to read.
///
/// A row group is skipped when, for some filter, the manifest's min/max for
/// that column show that no value in the group can satisfy it
/// ([`range_may_match`]). Skipping is conservative: a group is read unless it
/// is certain to contribute nothing.
pub fn plan(manifest: &Manifest, query: &Query) -> Result<Plan, QueryError> {
    if query.aggs.is_empty() {
        return Err(QueryError::NoAggregates);
    }
    let lookup = |name: &str| -> Result<usize, QueryError> {
        manifest.column_index(name).ok_or_else(|| QueryError::UnknownColumn(name.to_string()))
    };
    let schema = manifest.columns();

    let mut filters = Vec::with_capacity(query.filters.len());
    for f in &query.filters {
        let c = lookup(&f.column)?;
        if f.value.is_nan() {
            return Err(QueryError::NanFilter);
        }
        if f.value.ty() != schema[c].ty {
            return Err(QueryError::FilterType(f.column.clone()));
        }
        filters.push((c, f.op, f.value.clone()));
    }

    let group_by = match &query.group_by {
        None => None,
        Some(name) => {
            let c = lookup(name)?;
            if schema[c].ty == ColumnType::F64 {
                return Err(QueryError::BadGroupBy);
            }
            Some(c)
        }
    };

    let mut aggs = Vec::with_capacity(query.aggs.len());
    for a in &query.aggs {
        let col = match &a.column {
            Some(name) => Some(lookup(name)?),
            None => None,
        };
        match (a.func, col) {
            // There are no nulls, so count(column) is count(*): no need to read it.
            (AggFn::Count, _) => aggs.push((AggFn::Count, None)),
            (AggFn::Sum | AggFn::Avg, Some(c)) if schema[c].ty != ColumnType::Str => aggs.push((a.func, Some(c))),
            (AggFn::Min | AggFn::Max, Some(c)) => aggs.push((a.func, Some(c))),
            _ => return Err(QueryError::BadAggregate),
        }
    }

    let mut columns: Vec<usize> = filters.iter().map(|f| f.0).collect();
    columns.extend(group_by);
    columns.extend(aggs.iter().filter_map(|a| a.1));
    columns.sort_unstable();
    columns.dedup();

    let mut groups = Vec::new();
    for (g, group) in manifest.groups().iter().enumerate() {
        let may_match = filters.iter().all(|(c, op, value)| {
            let e = &group.chunks[*c];
            range_may_match(&e.min, &e.max, *op, value)
        });
        if may_match {
            groups.push(g);
        }
    }

    Ok(Plan { filters, group_by, aggs, columns, groups, groups_total: manifest.groups().len() })
}

/// Where the executor gets chunks from. Only verified blobs can be offered.
pub trait ChunkSource {
    /// The chunk named `name`, if held.
    fn chunk(&self, name: &Hash) -> Option<&VerifiedBlob>;
}

impl ChunkSource for BTreeMap<Hash, VerifiedBlob> {
    fn chunk(&self, name: &Hash) -> Option<&VerifiedBlob> {
        self.get(name)
    }
}

/// One cell of a result.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    /// No rows contributed (for example `min` over an empty selection).
    Null,
    /// Integer.
    I64(i64),
    /// Float.
    F64(f64),
    /// String.
    Str(String),
}

/// One result row.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// The group key (`None` when the query has no group-by).
    pub key: Option<Scalar>,
    /// One value per aggregate, in query order.
    pub values: Vec<Value>,
}

/// How much work an execution did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecStats {
    /// Row groups in the table.
    pub groups_total: u64,
    /// Row groups actually read.
    pub groups_scanned: u64,
    /// Chunks decoded.
    pub chunks_read: u64,
    /// Bytes decoded.
    pub bytes_read: u64,
    /// Values scanned (rows read times columns read).
    pub values_scanned: u64,
    /// Rows that passed every filter.
    pub rows_matched: u64,
}

/// The answer to a query.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    /// Rows, ascending by key.
    pub rows: Vec<Row>,
    /// Work done.
    pub stats: ExecStats,
}

impl QueryResult {
    /// A digest of the rows (not the stats). Two results have the same digest
    /// iff they are bit-identical, including the bits of every float.
    pub fn digest(&self) -> Hash {
        let mut out = Vec::new();
        out.extend_from_slice(&(self.rows.len() as u64).to_le_bytes());
        for row in &self.rows {
            match &row.key {
                None => out.push(0),
                Some(Scalar::I64(v)) => {
                    out.push(1);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                Some(Scalar::F64(v)) => {
                    out.push(2);
                    out.extend_from_slice(&v.to_bits().to_le_bytes());
                }
                Some(Scalar::Str(s)) => {
                    out.push(3);
                    out.extend_from_slice(&(s.len() as u64).to_le_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
            }
            for v in &row.values {
                match v {
                    Value::Null => out.push(0),
                    Value::I64(x) => {
                        out.push(1);
                        out.extend_from_slice(&x.to_le_bytes());
                    }
                    Value::F64(x) => {
                        out.push(2);
                        out.extend_from_slice(&x.to_bits().to_le_bytes());
                    }
                    Value::Str(s) => {
                        out.push(3);
                        out.extend_from_slice(&(s.len() as u64).to_le_bytes());
                        out.extend_from_slice(s.as_bytes());
                    }
                }
            }
        }
        Hash::of(&out)
    }
}

/// Running state of one aggregate for one group.
#[derive(Clone, Debug)]
struct Acc {
    count: u64,
    sum_i: i128,
    sum_f: f64,
    lo_i: i64,
    hi_i: i64,
    lo_f: f64,
    hi_f: f64,
    lo_s: Option<String>,
    hi_s: Option<String>,
}

impl Acc {
    fn new() -> Acc {
        Acc {
            count: 0,
            sum_i: 0,
            sum_f: 0.0,
            lo_i: i64::MAX,
            hi_i: i64::MIN,
            lo_f: f64::INFINITY,
            hi_f: f64::NEG_INFINITY,
            lo_s: None,
            hi_s: None,
        }
    }
}

/// Group keys seen so far, each mapped to a slot number.
enum Keys {
    None,
    I64(BTreeMap<i64, u32>),
    Str(BTreeMap<String, u32>),
}

fn apply_filter(col: &Column, op: CmpOp, value: &Scalar, sel: &mut [bool]) {
    match (col, value) {
        (Column::I64(v), Scalar::I64(x)) => {
            for (s, a) in sel.iter_mut().zip(v) {
                *s = *s && op.holds(a.cmp(x));
            }
        }
        (Column::F64(v), Scalar::F64(x)) => {
            for (s, a) in sel.iter_mut().zip(v) {
                // Neither side is NaN: chunks never hold NaN and the planner
                // rejects a NaN constant.
                *s = *s && a.partial_cmp(x).map(|o| op.holds(o)).unwrap_or(false);
            }
        }
        (Column::Str(sc), Scalar::Str(x)) => {
            // Compare each distinct string once, then look rows up by code.
            let pass: Vec<bool> = sc.dict().iter().map(|d| op.holds(d.as_bytes().cmp(x.as_bytes()))).collect();
            for (s, c) in sel.iter_mut().zip(sc.codes()) {
                *s = *s && pass[*c as usize];
            }
        }
        // The planner guarantees matching types; a mismatch selects nothing.
        _ => sel.iter_mut().for_each(|s| *s = false),
    }
}

/// Run a planned query.
///
/// * `manifest`, `plan` — the plan must have been made for this manifest.
/// * `source` — must hold every chunk in `plan.chunks(manifest)`.
///
/// Every chunk is checked against its manifest entry (name, size, type, row
/// count) before its values are used. All data read comes from the one
/// manifest passed in, so a result can never mix versions.
pub fn execute(manifest: &Manifest, plan: &Plan, source: &dyn ChunkSource) -> Result<QueryResult, QueryError> {
    let n_aggs = plan.aggs.len();
    let n_cols = manifest.columns().len();
    let mut stats = ExecStats { groups_total: plan.groups_total as u64, ..ExecStats::default() };

    let mut keys = match plan.group_by {
        None => Keys::None,
        Some(c) => match manifest.columns()[c].ty {
            ColumnType::I64 => Keys::I64(BTreeMap::new()),
            _ => Keys::Str(BTreeMap::new()),
        },
    };
    // accs[slot * n_aggs + a]
    let mut accs: Vec<Acc> = Vec::new();
    if plan.group_by.is_none() {
        accs.resize(n_aggs, Acc::new());
    }

    let mut cols: Vec<Option<Column>> = vec![None; n_cols];
    let mut sel: Vec<bool> = Vec::new();
    let mut slot_of: Vec<u32> = Vec::new();

    for &g in &plan.groups {
        let rows = manifest.groups()[g].rows as usize;
        for &c in &plan.columns {
            let entry = manifest.entry(g, c).ok_or(QueryError::Manifest(ManifestError::OutOfRange))?;
            let blob = source.chunk(&entry.name).ok_or(QueryError::MissingChunk(entry.name))?;
            manifest.check_blob(g, c, blob).map_err(QueryError::Manifest)?;
            let col = chunk::decode(blob).map_err(QueryError::Chunk)?;
            manifest.check_shape(g, c, &col).map_err(QueryError::Manifest)?;
            stats.chunks_read += 1;
            stats.bytes_read += blob.len() as u64;
            stats.values_scanned += rows as u64;
            cols[c] = Some(col);
        }
        stats.groups_scanned += 1;

        sel.clear();
        sel.resize(rows, true);
        for (c, op, value) in &plan.filters {
            if let Some(col) = &cols[*c] {
                apply_filter(col, *op, value, &mut sel);
            }
        }
        stats.rows_matched += sel.iter().filter(|s| **s).count() as u64;

        // Assign each selected row to a slot.
        let grouped = plan.group_by.is_some();
        if let Some(gc) = plan.group_by {
            slot_of.clear();
            slot_of.resize(rows, 0);
            match (&mut keys, cols[gc].as_ref()) {
                (Keys::I64(map), Some(Column::I64(v))) => {
                    let mut last: Option<(i64, u32)> = None;
                    for i in 0..rows {
                        if !sel[i] {
                            continue;
                        }
                        let k = v[i];
                        let slot = match last {
                            Some((lk, ls)) if lk == k => ls,
                            _ => {
                                let next = map.len() as u32;
                                let s = *map.entry(k).or_insert(next);
                                if s == next {
                                    accs.resize(accs.len() + n_aggs, Acc::new());
                                }
                                last = Some((k, s));
                                s
                            }
                        };
                        slot_of[i] = slot;
                    }
                }
                (Keys::Str(map), Some(Column::Str(sc))) => {
                    let mut code_slot = vec![u32::MAX; sc.dict().len()];
                    let codes = sc.codes();
                    for i in 0..rows {
                        if !sel[i] {
                            continue;
                        }
                        let code = codes[i] as usize;
                        if code_slot[code] == u32::MAX {
                            let next = map.len() as u32;
                            let s = match map.get(sc.dict()[code].as_str()) {
                                Some(s) => *s,
                                None => {
                                    map.insert(sc.dict()[code].clone(), next);
                                    accs.resize(accs.len() + n_aggs, Acc::new());
                                    next
                                }
                            };
                            code_slot[code] = s;
                        }
                        slot_of[i] = code_slot[code];
                    }
                }
                _ => return Err(QueryError::Manifest(ManifestError::ChunkMismatch)),
            }
        }

        for (a, (_, agg_col)) in plan.aggs.iter().enumerate() {
            let slot = |i: usize| if grouped { slot_of[i] as usize } else { 0 };
            match agg_col.and_then(|c| cols[c].as_ref()) {
                None => {
                    for i in 0..rows {
                        if sel[i] {
                            accs[slot(i) * n_aggs + a].count += 1;
                        }
                    }
                }
                Some(Column::I64(v)) => {
                    for i in 0..rows {
                        if sel[i] {
                            let acc = &mut accs[slot(i) * n_aggs + a];
                            let x = v[i];
                            acc.count += 1;
                            acc.sum_i += x as i128;
                            if x < acc.lo_i {
                                acc.lo_i = x;
                            }
                            if x > acc.hi_i {
                                acc.hi_i = x;
                            }
                        }
                    }
                }
                Some(Column::F64(v)) => {
                    for i in 0..rows {
                        if sel[i] {
                            let acc = &mut accs[slot(i) * n_aggs + a];
                            let x = v[i];
                            acc.count += 1;
                            acc.sum_f += x;
                            if x < acc.lo_f {
                                acc.lo_f = x;
                            }
                            if x > acc.hi_f {
                                acc.hi_f = x;
                            }
                        }
                    }
                }
                Some(Column::Str(sc)) => {
                    // Track the smallest and largest code per slot within this
                    // chunk, then fold the corresponding strings in once.
                    let mut span: BTreeMap<usize, (u32, u32)> = BTreeMap::new();
                    let codes = sc.codes();
                    for i in 0..rows {
                        if sel[i] {
                            let s = slot(i);
                            accs[s * n_aggs + a].count += 1;
                            let e = span.entry(s).or_insert((codes[i], codes[i]));
                            if codes[i] < e.0 {
                                e.0 = codes[i];
                            }
                            if codes[i] > e.1 {
                                e.1 = codes[i];
                            }
                        }
                    }
                    for (s, (lo, hi)) in span {
                        let acc = &mut accs[s * n_aggs + a];
                        let lo = &sc.dict()[lo as usize];
                        let hi = &sc.dict()[hi as usize];
                        if acc.lo_s.as_ref().is_none_or(|cur| lo.as_bytes() < cur.as_bytes()) {
                            acc.lo_s = Some(lo.clone());
                        }
                        if acc.hi_s.as_ref().is_none_or(|cur| hi.as_bytes() > cur.as_bytes()) {
                            acc.hi_s = Some(hi.clone());
                        }
                    }
                }
            }
        }

        for &c in &plan.columns {
            cols[c] = None;
        }
    }

    // Turn accumulators into values.
    let finish = |slot: usize| -> Result<Vec<Value>, QueryError> {
        let mut values = Vec::with_capacity(n_aggs);
        for (a, (func, agg_col)) in plan.aggs.iter().enumerate() {
            let acc = &accs[slot * n_aggs + a];
            let ty = agg_col.map(|c| manifest.columns()[c].ty);
            let v = match (func, ty) {
                (AggFn::Count, _) => Value::I64(acc.count as i64),
                _ if acc.count == 0 => Value::Null,
                (AggFn::Sum, Some(ColumnType::I64)) => {
                    Value::I64(i64::try_from(acc.sum_i).map_err(|_| QueryError::SumOverflow)?)
                }
                (AggFn::Sum, Some(ColumnType::F64)) => Value::F64(acc.sum_f),
                (AggFn::Avg, Some(ColumnType::I64)) => Value::F64(acc.sum_i as f64 / acc.count as f64),
                (AggFn::Avg, Some(ColumnType::F64)) => Value::F64(acc.sum_f / acc.count as f64),
                (AggFn::Min, Some(ColumnType::I64)) => Value::I64(acc.lo_i),
                (AggFn::Max, Some(ColumnType::I64)) => Value::I64(acc.hi_i),
                (AggFn::Min, Some(ColumnType::F64)) => Value::F64(acc.lo_f),
                (AggFn::Max, Some(ColumnType::F64)) => Value::F64(acc.hi_f),
                (AggFn::Min, Some(ColumnType::Str)) => acc.lo_s.clone().map(Value::Str).unwrap_or(Value::Null),
                (AggFn::Max, Some(ColumnType::Str)) => acc.hi_s.clone().map(Value::Str).unwrap_or(Value::Null),
                _ => return Err(QueryError::BadAggregate),
            };
            values.push(v);
        }
        Ok(values)
    };

    let mut rows = Vec::new();
    match &keys {
        Keys::None => rows.push(Row { key: None, values: finish(0)? }),
        Keys::I64(map) => {
            for (k, slot) in map {
                rows.push(Row { key: Some(Scalar::I64(*k)), values: finish(*slot as usize)? });
            }
        }
        Keys::Str(map) => {
            for (k, slot) in map {
                rows.push(Row { key: Some(Scalar::Str(k.clone())), values: finish(*slot as usize)? });
            }
        }
    }
    Ok(QueryResult { rows, stats })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datagen::{self, generate_sales, SalesSpec};
    use crate::rng::Rng;
    use std::cmp::Ordering;

    fn small() -> (datagen::Dataset, BTreeMap<Hash, VerifiedBlob>) {
        let ds = generate_sales(&SalesSpec { rows: 6_000, rows_per_group: 512, days: 60, seed: 11 });
        let store: BTreeMap<Hash, VerifiedBlob> = ds.chunks.iter().map(|b| (b.name(), b.clone())).collect();
        (ds, store)
    }

    /// Decode the whole table into rows, for the reference implementation.
    fn all_rows(ds: &datagen::Dataset, store: &BTreeMap<Hash, VerifiedBlob>) -> Vec<Vec<Scalar>> {
        let m = &ds.manifest;
        let mut out = Vec::new();
        for (g, group) in m.groups().iter().enumerate() {
            let cols: Vec<Column> =
                (0..m.columns().len()).map(|c| chunk::decode(&store[&m.entry(g, c).unwrap().name]).unwrap()).collect();
            for i in 0..group.rows as usize {
                out.push(cols.iter().map(|c| c.get(i).unwrap()).collect());
            }
        }
        out
    }

    /// A straightforward row-at-a-time implementation with no skipping.
    fn reference(m: &Manifest, rows: &[Vec<Scalar>], q: &Query) -> Vec<Row> {
        let idx = |n: &str| m.column_index(n).unwrap();
        let mut groups: Vec<(Option<Scalar>, Vec<&Vec<Scalar>>)> = Vec::new();
        for row in rows {
            let pass = q.filters.iter().all(|f| f.op.holds(row[idx(&f.column)].compare(&f.value).unwrap()));
            if !pass {
                continue;
            }
            let key = q.group_by.as_ref().map(|g| row[idx(g)].clone());
            match groups.iter_mut().find(|(k, _)| *k == key) {
                Some((_, members)) => members.push(row),
                None => groups.push((key, vec![row])),
            }
        }
        if q.group_by.is_none() && groups.is_empty() {
            groups.push((None, vec![]));
        }
        groups.sort_by(|a, b| match (&a.0, &b.0) {
            (Some(x), Some(y)) => x.compare(y).unwrap(),
            _ => Ordering::Equal,
        });
        groups
            .into_iter()
            .map(|(key, members)| {
                let values = q
                    .aggs
                    .iter()
                    .map(|a| {
                        if a.func == AggFn::Count {
                            return Value::I64(members.len() as i64);
                        }
                        if members.is_empty() {
                            return Value::Null;
                        }
                        let c = idx(a.column.as_ref().unwrap());
                        let vals: Vec<&Scalar> = members.iter().map(|r| &r[c]).collect();
                        let as_f = |s: &Scalar| match s {
                            Scalar::I64(v) => *v as f64,
                            Scalar::F64(v) => *v,
                            Scalar::Str(_) => unreachable!(),
                        };
                        let to_value = |s: &Scalar| match s {
                            Scalar::I64(v) => Value::I64(*v),
                            Scalar::F64(v) => Value::F64(*v),
                            Scalar::Str(v) => Value::Str(v.clone()),
                        };
                        match a.func {
                            AggFn::Sum => match vals[0] {
                                Scalar::I64(_) => {
                                    Value::I64(vals.iter().map(|s| if let Scalar::I64(v) = s { *v } else { 0 }).sum())
                                }
                                _ => Value::F64(vals.iter().fold(0.0, |acc, s| acc + as_f(s))),
                            },
                            AggFn::Avg => match vals[0] {
                                Scalar::I64(_) => {
                                    let total: i128 =
                                        vals.iter().map(|s| if let Scalar::I64(v) = s { *v as i128 } else { 0 }).sum();
                                    Value::F64(total as f64 / vals.len() as f64)
                                }
                                _ => Value::F64(vals.iter().fold(0.0, |acc, s| acc + as_f(s)) / vals.len() as f64),
                            },
                            AggFn::Min => to_value(vals.iter().min_by(|a, b| a.compare(b).unwrap()).unwrap()),
                            AggFn::Max => to_value(vals.iter().max_by(|a, b| a.compare(b).unwrap()).unwrap()),
                            AggFn::Count => unreachable!(),
                        }
                    })
                    .collect();
                Row { key, values }
            })
            .collect()
    }

    fn run(ds: &datagen::Dataset, store: &BTreeMap<Hash, VerifiedBlob>, q: &Query) -> QueryResult {
        let p = plan(&ds.manifest, q).unwrap();
        execute(&ds.manifest, &p, store).unwrap()
    }

    #[test]
    fn count_star_reads_no_chunks() {
        let (ds, store) = small();
        let r = run(&ds, &store, &Query::new().count());
        assert_eq!(r.rows, vec![Row { key: None, values: vec![Value::I64(6_000)] }]);
        assert_eq!(r.stats.chunks_read, 0);
    }

    #[test]
    fn date_filter_skips_row_groups() {
        let (ds, store) = small();
        let q =
            Query::new().filter("day", CmpOp::Ge, Scalar::I64(50)).group_by("region").agg(AggFn::Sum, "amount").count();
        let p = plan(&ds.manifest, &q).unwrap();
        // 60 days over 12 row groups: the last 10 days fall in 2 or 3 groups.
        assert!(p.groups.len() <= 3, "{:?}", p.groups);
        assert_eq!(p.groups_skipped(), 12 - p.groups.len());
        // day, region, amount
        assert_eq!(p.columns.len(), 3);
        assert_eq!(p.chunks(&ds.manifest).len(), p.groups.len() * 3);

        let got = execute(&ds.manifest, &p, &store).unwrap();
        let want = reference(&ds.manifest, &all_rows(&ds, &store), &q);
        assert_eq!(got.rows, want);
        assert_eq!(got.stats.groups_scanned as usize, p.groups.len());
    }

    #[test]
    fn skipping_never_changes_the_answer() {
        // Same query, planned with and without the date filter's pruning
        // (the unpruned plan is obtained by reading every group).
        let (ds, store) = small();
        let q = Query::new()
            .filter("day", CmpOp::Lt, Scalar::I64(7))
            .filter("quantity", CmpOp::Ge, Scalar::I64(3))
            .group_by("category")
            .agg(AggFn::Avg, "unit_price")
            .agg(AggFn::Max, "amount");
        let pruned = plan(&ds.manifest, &q).unwrap();
        let mut full = pruned.clone();
        full.groups = (0..ds.manifest.groups().len()).collect();
        assert!(pruned.groups.len() < full.groups.len());
        let a = execute(&ds.manifest, &pruned, &store).unwrap();
        let b = execute(&ds.manifest, &full, &store).unwrap();
        assert_eq!(a.rows, b.rows);
        assert_eq!(a.digest(), b.digest());
    }

    #[test]
    fn empty_selection() {
        let (ds, store) = small();
        let q = Query::new()
            .filter("day", CmpOp::Gt, Scalar::I64(10_000))
            .agg(AggFn::Sum, "amount")
            .agg(AggFn::Min, "region")
            .count();
        let r = run(&ds, &store, &q);
        assert_eq!(r.rows, vec![Row { key: None, values: vec![Value::Null, Value::Null, Value::I64(0)] }]);
        assert_eq!(r.stats.groups_scanned, 0);

        let grouped = Query::new().filter("day", CmpOp::Gt, Scalar::I64(10_000)).group_by("region").count();
        assert!(run(&ds, &store, &grouped).rows.is_empty());
    }

    #[test]
    fn random_queries_match_the_reference() {
        let (ds, store) = small();
        let table = all_rows(&ds, &store);
        let mut rng = Rng::new(2024);
        let ops = [CmpOp::Eq, CmpOp::Ne, CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge];
        let numeric = ["order_id", "day", "customer_id", "quantity", "unit_price", "amount"];
        let funcs = [AggFn::Sum, AggFn::Min, AggFn::Max, AggFn::Avg];
        let mut skipped_any = false;
        for _ in 0..150 {
            let mut q = Query::new();
            for _ in 0..rng.below(3) {
                let op = ops[rng.below(6) as usize];
                q = match rng.below(5) {
                    0 => q.filter("day", op, Scalar::I64(rng.below(60) as i64)),
                    1 => q.filter("quantity", op, Scalar::I64(1 + rng.below(10) as i64)),
                    2 => q.filter("amount", op, Scalar::F64((rng.below(40_000) as f64) / 100.0)),
                    3 => q.filter("region", op, Scalar::Str(datagen::REGIONS[rng.below(8) as usize].to_string())),
                    _ => q.filter("order_id", op, Scalar::I64(1_000_000 + rng.below(6_000) as i64)),
                };
            }
            q = match rng.below(4) {
                0 => q.group_by("region"),
                1 => q.group_by("category"),
                2 => q.group_by("day"),
                _ => q,
            };
            for _ in 0..1 + rng.below(3) {
                q = q.agg(funcs[rng.below(4) as usize], numeric[rng.below(6) as usize]);
            }
            if rng.below(2) == 0 {
                q = q.count();
            }
            if rng.below(4) == 0 {
                q = q.agg(AggFn::Min, "category").agg(AggFn::Max, "region");
            }

            let p = plan(&ds.manifest, &q).unwrap();
            skipped_any |= p.groups_skipped() > 0;
            let got = execute(&ds.manifest, &p, &store).unwrap();
            let want = reference(&ds.manifest, &table, &q);
            assert_eq!(got.rows, want, "query {q:?}");
        }
        assert!(skipped_any);
    }

    #[test]
    fn planner_rejects_bad_queries() {
        let (ds, _) = small();
        let m = &ds.manifest;
        assert_eq!(plan(m, &Query::new()), Err(QueryError::NoAggregates));
        assert_eq!(plan(m, &Query::new().agg(AggFn::Sum, "nope")), Err(QueryError::UnknownColumn("nope".to_string())));
        assert_eq!(
            plan(m, &Query::new().filter("day", CmpOp::Eq, Scalar::F64(1.0)).count()),
            Err(QueryError::FilterType("day".to_string()))
        );
        assert_eq!(
            plan(m, &Query::new().filter("amount", CmpOp::Eq, Scalar::F64(f64::NAN)).count()),
            Err(QueryError::NanFilter)
        );
        assert_eq!(plan(m, &Query::new().agg(AggFn::Sum, "region")), Err(QueryError::BadAggregate));
        assert_eq!(plan(m, &Query::new().group_by("amount").count()), Err(QueryError::BadGroupBy));
        let no_column = Query { aggs: vec![Agg { func: AggFn::Sum, column: None }], ..Query::new() };
        assert_eq!(plan(m, &no_column), Err(QueryError::BadAggregate));
    }

    #[test]
    fn missing_or_wrong_chunk_is_an_error_not_a_wrong_answer() {
        let (ds, mut store) = small();
        let q = Query::new().agg(AggFn::Sum, "quantity");
        let p = plan(&ds.manifest, &q).unwrap();
        let victim = p.chunks(&ds.manifest)[3];
        let removed = store.remove(&victim.name).unwrap();
        assert_eq!(execute(&ds.manifest, &p, &store), Err(QueryError::MissingChunk(victim.name)));

        // A source that hands back some *other* verified chunk under that name
        // is caught by the manifest check.
        struct Liar<'a>(&'a BTreeMap<Hash, VerifiedBlob>, Hash, VerifiedBlob);
        impl ChunkSource for Liar<'_> {
            fn chunk(&self, name: &Hash) -> Option<&VerifiedBlob> {
                if *name == self.1 {
                    Some(&self.2)
                } else {
                    self.0.get(name)
                }
            }
        }
        let other = store.values().next().unwrap().clone();
        assert_ne!(other.name(), removed.name());
        let liar = Liar(&store, victim.name, other);
        assert_eq!(execute(&ds.manifest, &p, &liar), Err(QueryError::Manifest(ManifestError::ChunkMismatch)));
    }

    #[test]
    fn digest_separates_results() {
        let (ds, store) = small();
        let a = run(&ds, &store, &Query::new().agg(AggFn::Sum, "amount"));
        let b = run(&ds, &store, &Query::new().agg(AggFn::Sum, "quantity"));
        let a2 = run(&ds, &store, &Query::new().agg(AggFn::Sum, "amount"));
        assert_eq!(a.digest(), a2.digest());
        assert_ne!(a.digest(), b.digest());
    }
}
