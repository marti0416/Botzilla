import sqlite3
import time
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI()

def log(message):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}")

# Stato condiviso per monitorare se il bot è online e la dimensione della coda
shared_state = {
    "is_online": True,
    "queue_size": 0,
    "n_a": 0
}

def get_db_connection():
    conn = sqlite3.connect("botzilla.db")
    conn.row_factory = sqlite3.Row
    return conn

# Endpoint per la dashboard principale che serve un file HTML
@app.get("/")
async def root():
    log("Dashboard principale richiesta")
    with open("dashboard.html", "r", encoding="utf-8") as f:
        html_content = f.read()
    return HTMLResponse(content=html_content)

# Endpoint API per ottenere le statistiche del bot, inclusi lo stato, la dimensione della coda, 
# il numero totale di messaggi, il tempo medio di esecuzione e i log recenti
@app.get("/api/stats")
async def get_stats():
    conn = get_db_connection()
    cursor = conn.cursor()
    
    cursor.execute("SELECT COUNT(*) as total FROM query_log") 
    total_messages = cursor.fetchone()["total"] 
    
    cursor.execute("SELECT AVG(total_duration) as avg_time FROM query_log WHERE DATE(time_request) = DATE('now')") 
    avg_row = cursor.fetchone()["avg_time"]
    avg_time = round(avg_row, 2) if avg_row else 0
    
    cursor.execute("SELECT COUNT(*) as no_answer FROM query_log WHERE DATE(time_request) = DATE('now') AND (total_duration IS NULL OR total_duration = 'errore')")
    no_answer_row = cursor.fetchone()["no_answer"]
    no_answer = no_answer_row if no_answer_row else 0
    
    cursor.execute("SELECT id, query, img, token_request, prompt_eval_duration, eval_duration, total_duration FROM query_log ORDER BY time_request DESC LIMIT 10")
    recent_logs = [dict(row) for row in cursor.fetchall()]
    
    conn.close()
    log(f"API /api/stats richiesta; queue_size={shared_state['queue_size']}, status={'Online' if shared_state['is_online'] else 'Offline'}")
    
    return {
        "status": "Online" if shared_state["is_online"] else "Offline",
        "queue_size": shared_state["queue_size"],
        "total_messages": total_messages,
        "avg_time": avg_time,
        "n_a": no_answer,
        "recent_logs": recent_logs
    }