import os

import pyodbc
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

# 1. Connect to your local SQL Server
SQL_CONN_STR = (
    "Driver={ODBC Driver 17 for SQL Server};"
    r"Server=DESKTOP-IJ27KS2\SQLEXPRESS;"
    "Database=FraudData;"
    "Trusted_Connection=yes;"
)

# 2. Connect to your Neo4j Cloud - credentials now come from .env, never hardcoded
NEO4J_URI = os.environ["NEO4J_URI"]
NEO4J_USER = os.environ["NEO4J_USER"]
NEO4J_PASS = os.environ["NEO4J_PASS"]


def _table_has_column(cursor, table: str, column: str) -> bool:
    cursor.execute(
        """
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
        """,
        table, column,
    )
    return cursor.fetchone() is not None


def migrate_data():
    sql_conn = pyodbc.connect(SQL_CONN_STR)
    sql_cursor = sql_conn.cursor()
    neo4j_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))

    print("Connected! Migrating data from SQL to Neo4j...")

    # Detect the velocity-detection column. Current schema names it "Timestamp";
    # older setups may still have the original "TransactionDate" name - support both
    # so this keeps working either way.
    timestamp_col = None
    for candidate in ("Timestamp", "TransactionDate"):
        if _table_has_column(sql_cursor, "GraphEdges", candidate):
            timestamp_col = candidate
            break
    if timestamp_col is None:
        print("Note: no Timestamp/TransactionDate column found on GraphEdges - "
              "velocity/structuring detection will be skipped until you add one.")
    else:
        print(f"Using GraphEdges.{timestamp_col} for velocity detection.")

    has_created_at = _table_has_column(sql_cursor, "GraphNodes", "CreatedAt")

    with neo4j_driver.session() as session:
        # Move Nodes (Entities)
        if has_created_at:
            sql_cursor.execute("SELECT NodeID, Label, Name, CreatedAt FROM GraphNodes")
        else:
            sql_cursor.execute("SELECT NodeID, Label, Name FROM GraphNodes")
        nodes = sql_cursor.fetchall()
        for row in nodes:
            if has_created_at and row.CreatedAt is not None:
                session.run("""
                MERGE (n:Entity {id: $id})
                SET n.label = $label, n.name = $name, n.createdAt = datetime($createdAt)
                """, id=row.NodeID, label=row.Label, name=row.Name,
                    createdAt=row.CreatedAt.isoformat())
            else:
                session.run("""
                MERGE (n:Entity {id: $id})
                SET n.label = $label, n.name = $name
                """, id=row.NodeID, label=row.Label, name=row.Name)
        print(f"Migrated {len(nodes)} nodes.")

        # Move Edges (Transactions)
        if timestamp_col:
            sql_cursor.execute(
                f"SELECT SourceNodeID, TargetNodeID, RelationshipType, Amount, "
                f"{timestamp_col} FROM GraphEdges"
            )
        else:
            sql_cursor.execute(
                "SELECT SourceNodeID, TargetNodeID, RelationshipType, Amount FROM GraphEdges"
            )
        edges = sql_cursor.fetchall()

        migrated_with_ts = 0
        for row in edges:
            params = {
                "source": row.SourceNodeID,
                "target": row.TargetNodeID,
                "rel_type": row.RelationshipType,
                "amount": float(row.Amount) if row.Amount is not None else None,
            }
            ts_value = getattr(row, timestamp_col) if timestamp_col else None
            if ts_value is not None:
                params["timestamp"] = ts_value.isoformat()
                session.run("""
                MATCH (a:Entity {id: $source}), (b:Entity {id: $target})
                MERGE (a)-[r:LINKED_TO {type: $rel_type}]->(b)
                SET r.amount = $amount, r.timestamp = datetime($timestamp)
                """, **params)
                migrated_with_ts += 1
            else:
                session.run("""
                MATCH (a:Entity {id: $source}), (b:Entity {id: $target})
                MERGE (a)-[r:LINKED_TO {type: $rel_type}]->(b)
                SET r.amount = $amount
                """, **params)

        print(f"Migrated {len(edges)} transactions ({migrated_with_ts} with a timestamp).")

    sql_conn.close()
    neo4j_driver.close()
    print("Migration complete!")


if __name__ == "__main__":
    migrate_data()
