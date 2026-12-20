//! Helpers shared by the simulator and TCP end-to-end tests.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use chorusdb_core::{chunk, ChunkEntry, CmpOp, Column, Hash, Manifest, Scalar, VerifiedBlob};
use chorusdb_engine::datagen::{generate_sales, Dataset, SalesSpec};
use chorusdb_engine::{execute, plan, AggFn, Query};

pub fn dataset() -> Dataset {
    generate_sales(&SalesSpec { rows: 40_000, rows_per_group: 2_000, days: 100, seed: 5 })
}

pub fn templates() -> Arc<Vec<Query>> {
    Arc::new(vec![
        Query::new().filter("day", CmpOp::Ge, Scalar::I64(90)).group_by("region").agg(AggFn::Sum, "amount").count(),
        Query::new()
            .filter("day", CmpOp::Ge, Scalar::I64(70))
            .filter("day", CmpOp::Lt, Scalar::I64(85))
            .group_by("category")
            .agg(AggFn::Avg, "unit_price"),
        Query::new().filter("day", CmpOp::Lt, Scalar::I64(10)).agg(AggFn::Max, "quantity"),
        Query::new().group_by("region").agg(AggFn::Sum, "quantity"),
        Query::new().agg(AggFn::Sum, "quantity").agg(AggFn::Min, "quantity"),
    ])
}

/// Reference answer for each template, computed straight from the dataset.
pub fn reference(ds: &Dataset, manifest: &Manifest, extra: &[VerifiedBlob]) -> Vec<Hash> {
    let mut store: BTreeMap<Hash, VerifiedBlob> = ds.chunks.iter().map(|b| (b.name(), b.clone())).collect();
    for b in extra {
        store.insert(b.name(), b.clone());
    }
    templates().iter().map(|q| execute(manifest, &plan(manifest, q).unwrap(), &store).unwrap().digest()).collect()
}

/// Version 2 of the table after adding `delta` to the quantity in `row`,
/// built here independently of the client's write path. Returns the new
/// value, the one new chunk and the new manifest.
pub fn add_to_quantity(ds: &Dataset, row: u64, delta: i64) -> (i64, VerifiedBlob, Manifest) {
    let qcol = ds.manifest.column_index("quantity").unwrap();
    let (g, off) = ds.manifest.locate_row(row).unwrap();
    let old_blob = &ds.chunks[g * ds.manifest.columns().len() + qcol];
    let Column::I64(mut values) = chunk::decode(old_blob).unwrap() else { panic!() };
    let new_value = values[off as usize] + delta;
    values[off as usize] = new_value;
    let new_col = Column::I64(values);
    let new_blob = VerifiedBlob::seal(Arc::from(chunk::encode(&new_col).unwrap()));
    let st = chunk::stats(&new_col).unwrap();
    let v2 = ds
        .manifest
        .with_replaced_chunk(
            g,
            qcol,
            ChunkEntry { name: new_blob.name(), bytes: new_blob.len() as u32, min: st.min, max: st.max },
        )
        .unwrap();
    (new_value, new_blob, v2)
}
