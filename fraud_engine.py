"""
fraud_engine.py
----------------
Multi-signal fraud risk scoring for the Entity/LINKED_TO graph in Neo4j.

Runs four independent detectors, each pure Cypher (no Graph Data Science
plugin required, so this works fine on Neo4j Aura Free):

  1. Cycles        - money loops of 2..6 hops (A -> B -> ... -> A)
  2. Funneling     - fan-in/fan-out imbalance + pass-through (layering) accounts
  3. Outliers      - transactions whose amount is a statistical outlier (z-score)
  4. Velocity      - 5+ transactions touching the same entity within 24 hours
                     (requires r.timestamp on relationships - see migrate.py)

Each signal contributes points to a per-node risk score (capped at 100) and
appends a plain-English reason. Nothing here needs GDS/APOC - only Cypher's
built-in aggregation functions.
"""

import os
from collections import defaultdict

from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

NEO4J_URI = os.environ["NEO4J_URI"]
NEO4J_USER = os.environ["NEO4J_USER"]
NEO4J_PASS = os.environ["NEO4J_PASS"]

_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))

# Tune these to your data. Points are additive per signal, capped at 100.
WEIGHTS = {
    "cycle": 40,
    "funnel": 25,
    "passthrough": 12,
    "outlier": 20,
    "velocity": 15,
}

FRAUD_THRESHOLD = 50  # riskScore >= this -> treated as "fraud" in the UI


# ---------------------------------------------------------------------------
# Signal 1: Cycles (rings)
# ---------------------------------------------------------------------------
CYCLE_QUERY = """
MATCH p = (a:Entity)-[:LINKED_TO*2..6]->(a)
WITH a, min(length(p)) AS cycleLen
RETURN a.id AS id, cycleLen
"""


# ---------------------------------------------------------------------------
# Signal 2: Fan-in / fan-out ("funneling") + pass-through / layering
# ---------------------------------------------------------------------------
FUNNEL_QUERY = """
MATCH (n:Entity)
OPTIONAL MATCH (n)<-[inRel:LINKED_TO]-(:Entity)
OPTIONAL MATCH (n)-[outRel:LINKED_TO]->(:Entity)
WITH n,
     count(DISTINCT inRel)               AS inDegree,
     count(DISTINCT outRel)              AS outDegree,
     coalesce(sum(inRel.amount), 0.0)    AS inSum,
     coalesce(sum(outRel.amount), 0.0)   AS outSum
WHERE inDegree >= 4 OR outDegree >= 4
RETURN n.id AS id, inDegree, outDegree, inSum, outSum
"""


# ---------------------------------------------------------------------------
# Signal 3: Amount outliers (z-score against the whole transaction set)
# ---------------------------------------------------------------------------
OUTLIER_QUERY = """
MATCH (:Entity)-[r:LINKED_TO]->(:Entity)
WHERE r.amount IS NOT NULL
WITH avg(r.amount) AS meanAmt, stDev(r.amount) AS sdAmt
MATCH (a:Entity)-[r:LINKED_TO]->(b:Entity)
WHERE r.amount IS NOT NULL AND sdAmt > 0
  AND abs(r.amount - meanAmt) / sdAmt >= 2.0
RETURN a.id AS sourceId, b.id AS targetId, r.amount AS amount,
       round(100.0 * abs(r.amount - meanAmt) / sdAmt) / 100.0 AS zScore
"""


# ---------------------------------------------------------------------------
# Signal 4: Velocity / structuring - 5+ txns touching a node within 24h
# Requires r.timestamp (datetime) to exist on relationships. If it doesn't,
# this query simply returns no rows (see migrate.py to add it).
# ---------------------------------------------------------------------------
VELOCITY_QUERY = """
MATCH (n:Entity)-[r:LINKED_TO]-()
WHERE r.timestamp IS NOT NULL
WITH n, r.timestamp AS ts ORDER BY ts
WITH n, collect(ts) AS times
WHERE size(times) >= 5
UNWIND range(0, size(times) - 5) AS i
WITH n, times[i] AS windowStart, times[i + 4] AS windowEnd
WHERE duration.between(windowStart, windowEnd).hours <= 24
RETURN DISTINCT n.id AS id
"""


def _run(query, **params):
    with _driver.session() as session:
        return list(session.run(query, **params))


def compute_risk_scores() -> dict:
    """Returns {node_id: {"score": int, "reasons": [str, ...]}}"""
    scores = defaultdict(lambda: {"score": 0, "reasons": []})

    for rec in _run(CYCLE_QUERY):
        nid = rec["id"]
        scores[nid]["score"] += WEIGHTS["cycle"]
        scores[nid]["reasons"].append(f"Part of a {rec['cycleLen']}-hop money loop")

    for rec in _run(FUNNEL_QUERY):
        nid = rec["id"]
        in_deg, out_deg = rec["inDegree"], rec["outDegree"]
        in_sum, out_sum = rec["inSum"], rec["outSum"]

        if in_deg >= 4 and out_deg <= 2:
            scores[nid]["score"] += WEIGHTS["funnel"]
            scores[nid]["reasons"].append(
                f"Fan-in: receives from {in_deg} sources but forwards to only {out_deg}"
            )
        elif out_deg >= 4 and in_deg <= 2:
            scores[nid]["score"] += WEIGHTS["funnel"]
            scores[nid]["reasons"].append(
                f"Fan-out: distributes to {out_deg} recipients from only {in_deg} source(s)"
            )

        if in_sum > 0 and out_sum > 0:
            passthrough_ratio = min(in_sum, out_sum) / max(in_sum, out_sum)
            if passthrough_ratio >= 0.85:
                scores[nid]["score"] += WEIGHTS["passthrough"]
                scores[nid]["reasons"].append(
                    "Pass-through account: inflow closely matches outflow (possible layering)"
                )

    for rec in _run(OUTLIER_QUERY):
        for nid in (rec["sourceId"], rec["targetId"]):
            scores[nid]["score"] += WEIGHTS["outlier"]
            scores[nid]["reasons"].append(
                f"Involved in an unusually large transaction (z-score {rec['zScore']})"
            )

    for rec in _run(VELOCITY_QUERY):
        nid = rec["id"]
        scores[nid]["score"] += WEIGHTS["velocity"]
        scores[nid]["reasons"].append(
            "5+ transactions touching this entity within a 24-hour window (possible structuring)"
        )

    for nid, data in scores.items():
        data["score"] = min(data["score"], 100)
        data["reasons"] = list(dict.fromkeys(data["reasons"]))  # de-dupe, keep order

    return scores


NETWORK_QUERY = """
MATCH (n:Entity)
OPTIONAL MATCH (n)-[r:LINKED_TO]->(m:Entity)
RETURN n.id AS id, n.name AS name, n.label AS label,
       toString(n.createdAt) AS createdAt,
       collect(
         CASE WHEN m IS NOT NULL
           THEN {
             source: n.id, target: m.id, amount: r.amount,
             type: r.type, timestamp: toString(r.timestamp)
           }
         END
       ) AS outLinks
"""


def get_risk_scored_network() -> dict:
    """Single call: full graph + per-node risk score + reasons, ready for the frontend.

    Edge dicts include `timestamp` (ISO-8601 string, or null if that transaction
    has none) and node dicts include `createdAt`, so the frontend can drive a
    time-based filter/scrubber without a second round trip.
    """
    risk = compute_risk_scores()
    nodes = []
    links = []

    for rec in _run(NETWORK_QUERY):
        nid = rec["id"]
        node_risk = risk.get(nid, {"score": 0, "reasons": []})
        nodes.append({
            "id": nid,
            "name": rec["name"],
            "group": rec["label"],
            "createdAt": rec["createdAt"],
            "riskScore": node_risk["score"],
            "reasons": node_risk["reasons"],
            "isFraud": node_risk["score"] >= FRAUD_THRESHOLD,
        })
        for link in rec["outLinks"]:
            if link is not None:
                links.append(link)
    print(f"Computed risk scores for {len(nodes)} nodes and {len(links)} links.")

    return {"nodes": nodes, "links": links}


def close():
    _driver.close()
    
print("Neo4j driver closed.")    
