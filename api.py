import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv
import uvicorn
import ollama

import fraud_engine

load_dotenv()

app = FastAPI()

# Local dev: browser pages opened as file:// send Origin "null", and a
# dev server on 127.0.0.1 sends its own origin - both are allowed below.
# Tighten ALLOWED_ORIGINS in .env before deploying this anywhere real.
ALLOWED_ORIGINS = os.environ.get("ALLOWED_ORIGINS", "*").split(",")

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ChatMessage(BaseModel):
    text: str


@app.get("/api/network")
def get_network_data():
    """
    Full graph + per-node fraud risk score (0-100) + human-readable reasons.
    All analysis (cycles, funneling, outliers, velocity) runs as Cypher
    against Neo4j inside fraud_engine.py - no SQL Server round trip needed
    here since migrate.py already keeps Neo4j in sync.
    """
    try:
        return fraud_engine.get_risk_scored_network()
    except Exception as e:
        return {"error": str(e)}


@app.post("/api/chat")
def ask_ai(msg: ChatMessage):
    graph_data = fraud_engine.get_risk_scored_network()

    # Only send the AI the flagged accounts + their reasons, not the whole
    # graph - keeps the prompt small and focuses the model on what matters.
    flagged = [n for n in graph_data["nodes"] if n["riskScore"] > 0]

    prompt = f"""
    You are an autonomous fraud investigator. A graph-based risk engine has
    already scored every entity (0-100) using cycle detection, fan-in/fan-out
    analysis, transaction amount outliers, and transaction velocity.

    Flagged entities and why:
    {flagged}

    User Question: {msg.text}

    Answer clearly, referencing specific entity IDs and the reasons they were
    flagged. If nothing is flagged, say so plainly rather than inventing risk.
    """

    try:
        response = ollama.chat(model='llama3.2:1b', messages=[{'role': 'user', 'content': prompt}])
        return {"reply": response['message']['content']}
    except Exception as e:
        return {"reply": f"AI Connection Error: {str(e)}"}


if __name__ == "__main__":
    print("AI Fraud API Running on port 8000")
    uvicorn.run(app, host="127.0.0.1", port=8000)
