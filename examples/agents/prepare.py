#!/usr/bin/env python3
"""Make the dataset the agents explore: a wholesale trading company.

The rows are the Orders-22 data (made by DuckDB's `tpch` extension; see
docs/BENCHMARKS.md, section 6), because that data is at hand and its 22
answers are already checked through chorusdb. The
tables and columns are renamed to plain business names, so that an agent
asked an open question does not simply recite the benchmark's 22 queries.

    python prepare.py <folder> [--sf 0.3]

Writes one Parquet file per table into <folder>.
"""
import argparse
import os

import duckdb

# new table name: (the generator's table, [(new column, its column there, what it is)])
TABLES = {
    "regions": ("region", [
        ("region_id", "r_regionkey", "key"),
        ("region_name", "r_name", "one of five world regions"),
    ]),
    "countries": ("nation", [
        ("country_id", "n_nationkey", "key"),
        ("country_name", "n_name", "25 countries"),
        ("region_id", "n_regionkey", "-> regions"),
    ]),
    "customers": ("customer", [
        ("customer_id", "c_custkey", "key"),
        ("customer_name", "c_name", ""),
        ("country_id", "c_nationkey", "-> countries"),
        ("phone", "c_phone", ""),
        ("account_balance", "c_acctbal", "money the customer has on account; can be negative"),
        ("market_segment", "c_mktsegment", "the line of business the customer is in"),
        ("note", "c_comment", "free text"),
    ]),
    "suppliers": ("supplier", [
        ("supplier_id", "s_suppkey", "key"),
        ("supplier_name", "s_name", ""),
        ("country_id", "s_nationkey", "-> countries"),
        ("phone", "s_phone", ""),
        ("account_balance", "s_acctbal", ""),
        ("note", "s_comment", "free text"),
    ]),
    "products": ("part", [
        ("product_id", "p_partkey", "key"),
        ("product_name", "p_name", ""),
        ("manufacturer", "p_mfgr", ""),
        ("brand", "p_brand", ""),
        ("product_type", "p_type", "three words: finish class, finish, material"),
        ("size", "p_size", "1 to 50"),
        ("container", "p_container", "how it is packed"),
        ("list_price", "p_retailprice", "price per unit"),
        ("note", "p_comment", "free text"),
    ]),
    "supply_offers": ("partsupp", [
        ("product_id", "ps_partkey", "-> products"),
        ("supplier_id", "ps_suppkey", "-> suppliers"),
        ("available_quantity", "ps_availqty", "units this supplier can deliver"),
        ("supply_cost", "ps_supplycost", "what one unit costs us from this supplier"),
        ("note", "ps_comment", "free text"),
    ]),
    "orders": ("orders", [
        ("order_id", "o_orderkey", "key"),
        ("customer_id", "o_custkey", "-> customers"),
        ("status", "o_orderstatus", "F = all lines shipped, O = none yet, P = some"),
        ("total_price", "o_totalprice", "sum over the order's lines after discount and tax"),
        ("order_date", "o_orderdate", ""),
        ("priority", "o_orderpriority", "1-URGENT to 5-LOW"),
        ("clerk", "o_clerk", "who took the order"),
        ("note", "o_comment", "free text"),
    ]),
    "order_lines": ("lineitem", [
        ("order_id", "l_orderkey", "-> orders"),
        ("line_number", "l_linenumber", "1 to 7 within the order"),
        ("product_id", "l_partkey", "-> products"),
        ("supplier_id", "l_suppkey", "-> suppliers"),
        ("quantity", "l_quantity", "units"),
        ("extended_price", "l_extendedprice", "quantity x list price, before discount and tax"),
        ("discount", "l_discount", "fraction, 0.00 to 0.10"),
        ("tax", "l_tax", "fraction, 0.00 to 0.08"),
        ("return_flag", "l_returnflag", "R = returned, A = accepted, N = not yet known"),
        ("line_status", "l_linestatus", "F = shipped, O = open"),
        ("ship_date", "l_shipdate", ""),
        ("commit_date", "l_commitdate", "the date we promised"),
        ("receipt_date", "l_receiptdate", "the date the customer got it"),
        ("ship_instructions", "l_shipinstruct", ""),
        ("ship_mode", "l_shipmode", "AIR, RAIL, SHIP, TRUCK, ..."),
        ("note", "l_comment", "free text"),
    ]),
}


def dictionary(counts):
    """The description of the tables an agent is given."""
    out = []
    for table, (_, columns) in TABLES.items():
        out.append(f"{table}  ({counts[table]:,} rows)")
        for name, _, what in columns:
            out.append(f"    {name}" + (f"  -- {what}" if what else ""))
    return "\n".join(out) + "\n"


def main():
    args = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    args.add_argument("folder")
    args.add_argument("--sf", type=float, default=0.3)
    args = args.parse_args()
    os.makedirs(args.folder, exist_ok=True)
    con = duckdb.connect()
    con.execute("LOAD tpch")
    con.execute(f"CALL dbgen(sf={args.sf})")
    counts = {}
    for table, (source, columns) in TABLES.items():
        select = ", ".join(f"{old} AS {new}" for new, old, _ in columns)
        con.execute(f"COPY (SELECT {select} FROM {source}) TO '{args.folder}/{table}.parquet' (FORMAT parquet)")
        counts[table] = con.execute(f"SELECT count(*) FROM {source}").fetchone()[0]
    with open(os.path.join(args.folder, "..", "dictionary.txt"), "w") as f:
        f.write(dictionary(counts))
    total = sum(os.path.getsize(os.path.join(args.folder, f"{t}.parquet")) for t in TABLES)
    print(f"{len(TABLES)} tables, {total} bytes in {args.folder}")


if __name__ == "__main__":
    main()
