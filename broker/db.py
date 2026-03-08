import json
import sqlite3
import threading
import time


class SQLServer:
    def __init__(self, db_file="database.db"):
        self.db_file = db_file
        self.conn = sqlite3.connect(self.db_file, check_same_thread=False)
        self.__init__db()

    def __init__db(self):
        cursor = self.conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY,
                password TEXT NOT NULL
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
            client_id TEXT PRIMARY KEY,
            session_data TEXT,
            expiry_ts INTEGER NOT NULL
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT,
                payload TEXT,
                qos INTEGER,
                retain INTEGER DEFAULT 0,
                timestamp INTEGER DEFAULT (strftime('%s','now'))
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS pending_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT,
                packet_id INTEGER,
                topic TEXT,
                payload TEXT,
                qos INTEGER,
                direction TEXT, -- 'in' (from client) or 'out' (to client)
                timestamp INTEGER DEFAULT (strftime('%s','now'))
            )
        """)
        self.conn.commit()
        cursor.close()

    def authenticate(self, username, password):
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT * FROM users WHERE username=? AND password=?", (username, password)
        )
        r = cursor.fetchone()
        cursor.close()
        return r is not None

    def save_session(self, client_id, session_data: dict, expiry_seconds=0):
        if not client_id:
            return

        cursor = self.conn.cursor()
        expiry_ts = int(time.time()) + expiry_seconds if expiry_seconds > 0 else 0
        cursor.execute(
            "INSERT OR REPLACE INTO sessions (client_id, session_data, expiry_ts) VALUES(?,?,?)",
            (client_id, json.dumps(session_data), expiry_ts),
        )
        self.conn.commit()
        cursor.close()

    def load_session(self, client_id):
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                "SELECT session_data, expiry_ts FROM sessions WHERE client_id=?",
                (client_id,),
            )
            r = cursor.fetchone()
            if not r:
                return None

            session_data_json, expiry_ts = r

            if expiry_ts and expiry_ts < int(time.time()):
                cursor.execute("DELETE FROM sessions WHERE client_id=?", (client_id,))
                self.conn.commit()
                return None

            try:
                r = json.loads(session_data_json)
                return r
            except Exception:
                return None
        finally:
            cursor.close()

    def delete_session(self, client_id):
        if not client_id:
            return
        cursor = self.conn.cursor()
        cursor.execute(
            "DELETE FROM sessions WHERE client_id=?",
            (client_id,),
        )
        self.conn.commit()
        cursor.close()

    def delete_expired_sessions(self):
        cursor = self.conn.cursor()
        cursor.execute(
            "DELETE FROM sessions WHERE expiry_ts > 0 AND expiry_ts < ?",
            (int(time.time()),),
        )
        self.conn.commit()
        cursor.close()

    def insert_message(self, topic, payload, qos=0, retain=0):
        cursor = self.conn.cursor()
        cursor.execute(
            "INSERT INTO messages (topic,payload,qos,retain) VALUES(?,?,?,?)",
            (topic, payload, qos, retain),
        )
        self.conn.commit()
        cursor.close()

    def load_last_messages(self, topic, limit=10):
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT payload,qos,timestamp,retain FROM messages WHERE topic=? ORDER BY id DESC LIMIT ?",
            (topic, limit),
        )
        r = cursor.fetchall()
        cursor.close()
        return r

    def add_pending(self, client_id, packet_id, topic, payload, qos, direction):
        cursor = self.conn.cursor()
        cursor.execute(
            "INSERT INTO pending_messages (client_id,packet_id,topic,payload,qos,direction) VALUES (?,?,?,?,?,?)",
            (client_id, packet_id, topic, payload, qos, direction),
        )
        self.conn.commit()
        cursor.close()

    def list_topics_history(self):
        cursor = self.conn.cursor()
        cursor.execute("SELECT DISTINCT topic FROM messages ORDER BY topic")
        rows = cursor.fetchall()
        cursor.close()
        return [r[0] for r in rows]

    def list_pending(self, limit=200):
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT client_id,packet_id,topic,payload,qos,direction,timestamp "
            "FROM pending_messages ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        r = cursor.fetchall()
        cursor.close()
        return r

    def remove_pending(self, client_id, packet_id, direction=None):
        cursor = self.conn.cursor()
        if direction:
            cursor.execute(
                "DELETE FROM pending_messages WHERE client_id=? AND packet_id=? AND direction=?",
                (client_id, packet_id, direction),
            )
        else:
            cursor.execute(
                "DELETE FROM pending_messages WHERE client_id=? AND packet_id=?",
                (client_id, packet_id),
            )
        self.conn.commit()
        cursor.close()

    def load_pending_for_client(self, client_id):
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT packet_id, topic, payload, qos, direction FROM pending_messages WHERE client_id=?",
            (client_id,),
        )
        r = cursor.fetchall()
        cursor.close()
        return r
