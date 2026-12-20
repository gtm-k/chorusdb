//! A seedable synthetic sales table.
//!
//! Rows are generated in date order, the way a sales log is written, so a row
//! group covers a narrow range of days and date filters can skip most groups.
//!
//! | column        | type | contents                                        |
//! |---------------|------|-------------------------------------------------|
//! | `order_id`    | i64  | 1,000,000 + row number                          |
//! | `day`         | i64  | day index, 0 ..= days-1, never decreasing       |
//! | `region`      | str  | one of 8, skewed                                |
//! | `category`    | str  | one of 12, skewed                               |
//! | `customer_id` | i64  | 1 ..= 50,000, skewed toward low ids             |
//! | `quantity`    | i64  | 1 ..= 10, skewed toward small                   |
//! | `unit_price`  | f64  | depends on category, in cents                   |
//! | `amount`      | f64  | quantity x unit_price x (1 - discount), in cents|
//!
//! The same [`SalesSpec`] always produces the same bytes, hence the same chunk
//! names and the same manifest name.

use std::sync::Arc;

use chorusdb_core::chunk::{self, StrColumn};
use chorusdb_core::{ChunkEntry, Column, ColumnSpec, ColumnType, Manifest, RowGroup, VerifiedBlob};

use crate::rng::{cdf, Rng};

/// Region names.
pub const REGIONS: [&str; 8] = ["north", "south", "east", "west", "central", "coastal", "mountain", "islands"];
const REGION_WEIGHTS: [f64; 8] = [30.0, 20.0, 15.0, 12.0, 9.0, 7.0, 4.0, 3.0];

/// Category names.
pub const CATEGORIES: [&str; 12] = [
    "grocery",
    "apparel",
    "electronics",
    "home",
    "toys",
    "sports",
    "beauty",
    "garden",
    "books",
    "auto",
    "pet",
    "office",
];
const CATEGORY_WEIGHTS: [f64; 12] = [24.0, 16.0, 12.0, 10.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 3.0, 2.0];
const CATEGORY_BASE_PRICE: [f64; 12] = [6.0, 35.0, 240.0, 60.0, 22.0, 48.0, 18.0, 30.0, 14.0, 85.0, 16.0, 12.0];

const DISCOUNTS: [f64; 4] = [0.0, 0.05, 0.10, 0.20];
const DISCOUNT_WEIGHTS: [f64; 4] = [70.0, 15.0, 10.0, 5.0];

/// The first `order_id`.
pub const FIRST_ORDER_ID: i64 = 1_000_000;

/// Column names, in schema order.
pub const COLUMN_NAMES: [&str; 8] =
    ["order_id", "day", "region", "category", "customer_id", "quantity", "unit_price", "amount"];

/// What to generate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SalesSpec {
    /// Number of rows.
    pub rows: u64,
    /// Rows per row group (the last group may be shorter).
    pub rows_per_group: u32,
    /// Number of days the table spans.
    pub days: u32,
    /// Seed; the output is a pure function of this struct.
    pub seed: u64,
}

/// A generated table: its manifest and every chunk.
#[derive(Clone, Debug)]
pub struct Dataset {
    /// The manifest.
    pub manifest: Manifest,
    /// The manifest's bytes, named.
    pub manifest_blob: VerifiedBlob,
    /// Every chunk, row group by row group, columns in schema order.
    pub chunks: Vec<VerifiedBlob>,
}

impl Dataset {
    /// Total chunk bytes.
    pub fn chunk_bytes(&self) -> u64 {
        self.chunks.iter().map(|c| c.len() as u64).sum()
    }
}

/// The sales table's schema.
pub fn sales_schema() -> Vec<ColumnSpec> {
    let types = [
        ColumnType::I64,
        ColumnType::I64,
        ColumnType::Str,
        ColumnType::Str,
        ColumnType::I64,
        ColumnType::I64,
        ColumnType::F64,
        ColumnType::F64,
    ];
    COLUMN_NAMES.iter().zip(types).map(|(name, ty)| ColumnSpec { name: name.to_string(), ty }).collect()
}

fn round_cents(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// Generate the table described by `spec`.
///
/// Panics only if `spec.rows_per_group` is zero or above the chunk row limit,
/// or `spec.days` is zero — these are programming errors in the caller.
pub fn generate_sales(spec: &SalesSpec) -> Dataset {
    assert!(spec.rows_per_group > 0 && spec.rows_per_group <= chunk::MAX_ROWS);
    assert!(spec.days > 0);
    let mut rng = Rng::new(spec.seed);
    let region_cdf = cdf(&REGION_WEIGHTS);
    let category_cdf = cdf(&CATEGORY_WEIGHTS);
    let discount_cdf = cdf(&DISCOUNT_WEIGHTS);

    let mut groups = Vec::new();
    let mut chunks = Vec::new();
    let mut row = 0u64;
    while row < spec.rows {
        let n = (spec.rows - row).min(spec.rows_per_group as u64) as usize;
        let mut order_id = Vec::with_capacity(n);
        let mut day = Vec::with_capacity(n);
        let mut region: Vec<&str> = Vec::with_capacity(n);
        let mut category: Vec<&str> = Vec::with_capacity(n);
        let mut customer_id = Vec::with_capacity(n);
        let mut quantity = Vec::with_capacity(n);
        let mut unit_price = Vec::with_capacity(n);
        let mut amount = Vec::with_capacity(n);

        for i in 0..n as u64 {
            let r = row + i;
            order_id.push(FIRST_ORDER_ID + r as i64);
            day.push(((r as u128 * spec.days as u128) / spec.rows as u128) as i64);
            region.push(REGIONS[rng.pick(&region_cdf)]);
            let cat = rng.pick(&category_cdf);
            category.push(CATEGORIES[cat]);
            let u = rng.f64();
            customer_id.push(1 + (u * u * 50_000.0) as i64);
            let u = rng.f64();
            let q = 1 + (u * u * u * 10.0) as i64;
            quantity.push(q);
            let price = round_cents(CATEGORY_BASE_PRICE[cat] * (0.6 + 0.8 * rng.f64()));
            unit_price.push(price);
            let discount = DISCOUNTS[rng.pick(&discount_cdf)];
            amount.push(round_cents(q as f64 * price * (1.0 - discount)));
        }

        let columns = [
            Column::I64(order_id),
            Column::I64(day),
            Column::Str(StrColumn::from_values(&region)),
            Column::Str(StrColumn::from_values(&category)),
            Column::I64(customer_id),
            Column::I64(quantity),
            Column::F64(unit_price),
            Column::F64(amount),
        ];
        let mut entries = Vec::with_capacity(columns.len());
        for col in &columns {
            let bytes = chunk::encode(col).expect("generated column is valid");
            let stats = chunk::stats(col).expect("generated column is valid");
            let blob = VerifiedBlob::seal(Arc::from(bytes));
            entries.push(ChunkEntry { name: blob.name(), bytes: blob.len() as u32, min: stats.min, max: stats.max });
            chunks.push(blob);
        }
        groups.push(RowGroup { rows: n as u32, chunks: entries });
        row += n as u64;
    }

    let manifest = Manifest::new(sales_schema(), groups).expect("generated manifest is valid");
    let manifest_blob = VerifiedBlob::seal(Arc::from(manifest.encode()));
    Dataset { manifest, manifest_blob, chunks }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::Scalar;

    #[test]
    fn same_spec_same_table() {
        let spec = SalesSpec { rows: 5_000, rows_per_group: 1_000, days: 30, seed: 7 };
        let a = generate_sales(&spec);
        let b = generate_sales(&spec);
        assert_eq!(a.manifest_blob.name(), b.manifest_blob.name());
        let c = generate_sales(&SalesSpec { seed: 8, ..spec });
        assert_ne!(a.manifest_blob.name(), c.manifest_blob.name());
    }

    #[test]
    fn shape_and_consistency() {
        let spec = SalesSpec { rows: 4_500, rows_per_group: 1_000, days: 30, seed: 1 };
        let ds = generate_sales(&spec);
        let m = &ds.manifest;
        assert_eq!(m.total_rows(), 4_500);
        assert_eq!(m.groups().len(), 5);
        assert_eq!(m.groups()[4].rows, 500);
        assert_eq!(m.columns().len(), 8);
        assert_eq!(ds.chunks.len(), 40);
        assert_eq!(m.total_bytes(), ds.chunk_bytes());
        assert_eq!(Manifest::decode(&ds.manifest_blob).unwrap(), *m);

        // Every chunk matches its manifest entry, including min and max.
        for g in 0..5 {
            for c in 0..8 {
                let blob = &ds.chunks[g * 8 + c];
                m.check_blob(g, c, blob).unwrap();
                let col = chunk::decode(blob).unwrap();
                m.check_stats(g, c, &col).unwrap();
            }
        }
    }

    #[test]
    fn days_are_ordered_and_span_the_range() {
        let spec = SalesSpec { rows: 10_000, rows_per_group: 1_000, days: 100, seed: 3 };
        let ds = generate_sales(&spec);
        let day = ds.manifest.column_index("day").unwrap();
        let mut prev_max = -1;
        for g in ds.manifest.groups() {
            let (Scalar::I64(lo), Scalar::I64(hi)) = (&g.chunks[day].min, &g.chunks[day].max) else {
                panic!("day is i64");
            };
            assert!(*lo >= prev_max && lo <= hi);
            prev_max = *hi;
        }
        assert_eq!(prev_max, 99);
        // Each group covers about a tenth of the days: date filters can skip.
        let g0 = &ds.manifest.groups()[0].chunks[day];
        assert_eq!((g0.min.clone(), g0.max.clone()), (Scalar::I64(0), Scalar::I64(9)));
    }

    #[test]
    fn values_are_in_their_documented_ranges() {
        let spec = SalesSpec { rows: 20_000, rows_per_group: 4_096, days: 10, seed: 5 };
        let ds = generate_sales(&spec);
        let m = &ds.manifest;
        for g in m.groups() {
            let get = |name: &str| &g.chunks[m.column_index(name).unwrap()];
            assert!(get("quantity").min.compare(&Scalar::I64(1)).unwrap().is_ge());
            assert!(get("quantity").max.compare(&Scalar::I64(10)).unwrap().is_le());
            assert!(get("customer_id").min.compare(&Scalar::I64(1)).unwrap().is_ge());
            assert!(get("customer_id").max.compare(&Scalar::I64(50_000)).unwrap().is_le());
            assert!(get("unit_price").min.compare(&Scalar::F64(0.0)).unwrap().is_gt());
            assert!(get("amount").min.compare(&Scalar::F64(0.0)).unwrap().is_gt());
        }
    }
}
