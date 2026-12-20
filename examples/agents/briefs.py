#!/usr/bin/env python3
"""The instructions each agent in the measurement was given.

    python briefs.py same  <run folder> a03     # the brief of agent a03 in the "same job" group
    python briefs.py split <run folder> a03     # ... in the "one job, split" group

Two groups of ten agents:

* same:  every agent gets the same open job, word for word. This stands
         for several agents (or several people's agents) set to the same
         question without knowing of each other.
* split: one job cut into ten topics by a lead, one topic per agent.
         This stands for an orchestrated group.

No agent is told what is being measured, or sees another agent's work.
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

COMMON = """You are a data analyst at a wholesale trading company.

{job}

The only way to look at the company's data is this command. It runs one SQL query (DuckDB dialect) and prints the result:

    {ask} "SELECT ..."

Put the query in double quotes and use single quotes for text values inside it.

Rules:
- You may run up to {cap} queries. The tool counts them and tells you how many are left; queries that fail with an error are not counted.
- One SELECT statement per call (WITH ... SELECT is fine). At most 40 rows are shown, so aggregate.
- Run the queries one after another, never several at once.
- Use only this command. Do not read, search or write files, do not use any other tool, and do not start other agents.
- When your queries are used up, or earlier if you have what you need, reply with your report and stop: at most five findings, one sentence each, with the numbers that back it. No more than 150 words.

The tables (rows, then columns):

{dictionary}
Order dates run from 1992 to 1998. All money is in one currency.
The company's definition of revenue for one order line: extended_price * (1 - discount).
"""

SAME_JOB = (
    "Your job: management wants to know where the company's revenue comes from and where it is at risk. "
    "Explore the data and find the five most important facts about the business."
)

SPLIT_JOB = (
    "You are one of ten analysts preparing the company's annual business review. Each analyst has one topic; "
    "the others are covered by your colleagues, so stay on yours.\n\nYour topic: {topic}"
)

TOPICS = [
    "Revenue over time: by year and quarter, growth, seasonality.",
    "Geography: revenue by customer region and country, and trade between regions (where the customer is against where the supplier is).",
    "Customers: how concentrated revenue is among the largest customers, market segments, account balances, customers who never ordered.",
    "Products: which brands, types, sizes and containers sell the most and the least.",
    "Pricing and discounts: how much discount is given, on what, and what it costs in revenue; tax.",
    "Delivery performance: how often goods arrive after the promised date, by ship mode, by year, by supplier country.",
    "Returns: what share of goods comes back and what it is worth, by product type, customer segment and country.",
    "Suppliers: which suppliers and supplier countries carry the most revenue, and how much stock they can deliver.",
    "Order handling: order priorities, order status, order size (lines and value per order), and the clerks who take the orders.",
    "Profitability: margin (revenue minus supply cost of the units sold), by product type, customer country and year.",
]


def brief(group, run, agent):
    with open(os.path.join(run, "config.json")) as f:
        config = json.load(f)
    with open(os.path.join(run, "..", "dictionary.txt")) as f:
        dictionary = f.read()
    if group == "same":
        job = SAME_JOB
    else:
        job = SPLIT_JOB.format(topic=TOPICS[int(agent[1:]) - 1])
    return COMMON.format(job=job, ask=os.path.join(os.path.abspath(run), agent, "ask"), cap=config["cap"], dictionary=dictionary)


if __name__ == "__main__":
    print(brief(sys.argv[1], sys.argv[2], sys.argv[3]))
