import os
import sqlite3
import yaml
import psycopg2
from psycopg2.extras import RealDictCursor

# Load config
CONFIG_PATH = os.environ.get("PIPELINE_CONFIG_PATH", os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(__file__))), 
    "config", 
    "pipeline_config.yaml"
))

def load_config():
    with open(CONFIG_PATH, "r") as f:
        return yaml.safe_load(f)

config = load_config()

def get_db_connection(target="oltp"):
    """
    Returns a database connection. Attempts PostgreSQL first, 
    falls back to SQLite for testing/standalone runs.
    """
    db_config = config["database"][target]
    
    # Check environment variable for SQLite fallback (e.g. for unit testing)
    use_sqlite = os.environ.get("USE_SQLITE", "false").lower() == "true"
    sqlite_path = os.environ.get("SQLITE_PATH", f"/tmp/supply_chain_{target}.db")
    
    if use_sqlite:
        conn = sqlite3.connect(sqlite_path)
        conn.row_factory = sqlite3.Row
        return conn
        
    try:
        conn = psycopg2.connect(
            host=db_config["host"],
            port=db_config["port"],
            user=db_config["user"],
            password=db_config["password"],
            dbname=db_config["dbname"]
        )
        return conn
    except Exception as e:
        # Fallback to local SQLite if Postgres is unavailable and we aren't strict
        if os.environ.get("STRICT_DB", "false").lower() == "true":
            raise e
        print(f"Warning: PostgreSQL connection failed ({e}). Falling back to SQLite at {sqlite_path}.")
        # Ensure directories exist
        os.makedirs(os.path.dirname(sqlite_path), exist_ok=True)
        conn = sqlite3.connect(sqlite_path)
        conn.row_factory = sqlite3.Row
        # Enable foreign keys in SQLite
        conn.execute("PRAGMA foreign_keys = ON;")
        return conn

def execute_query(conn, query, params=None, commit=True):
    """Executes a query and returns cursor."""
    is_sqlite = isinstance(conn, sqlite3.Connection)
    if is_sqlite:
        # SQLite uses ? instead of %s for placeholders, convert standard %s to ?
        query = query.replace("%s", "?")
        cursor = conn.cursor()
    else:
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
    cursor.execute(query, params or ())
    if commit:
        conn.commit()
    return cursor

def execute_batch(conn, query, params_list, commit=True):
    """Executes a query batch."""
    is_sqlite = isinstance(conn, sqlite3.Connection)
    if is_sqlite:
        query = query.replace("%s", "?")
        cursor = conn.cursor()
        cursor.executemany(query, params_list)
    else:
        cursor = conn.cursor()
        psycopg2.extras.execute_batch(cursor, query, params_list)
    if commit:
        conn.commit()
    return cursor
