import json
import os

from flask import Flask, Response, jsonify, request
from werkzeug.security import generate_password_hash, check_password_hash
from services.aws_client import client as aws_client
from services.container_voice_service import synthesize_speech

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 16 * 1024

# Without a database (the plain container blueprint) users live in memory.
users = {}


def database_settings():
    """Connection settings DavDeploy's container + PostgreSQL blueprint injects, or None."""
    host = os.environ.get("DATABASE_HOST")
    if not host:
        return None
    secret = json.loads(os.environ["DATABASE_SECRET"])
    return {
        "host": host,
        "port": int(os.environ.get("DATABASE_PORT", "5432")),
        "dbname": os.environ.get("DATABASE_NAME", "application"),
        "user": secret.get("username") or os.environ.get("DATABASE_USER"),
        "password": secret["password"],
        "sslmode": "require",
        "connect_timeout": 5,
    }


def cache():
    """The Redis-compatible cache DavDeploy's cache add-on injects, or None."""
    host = os.environ.get("REDIS_HOST")
    if not host:
        return None
    import redis

    return redis.Redis(host=host, port=int(os.environ.get("REDIS_PORT", "6379")),
                       ssl=os.environ.get("REDIS_TLS") == "true", socket_timeout=5, decode_responses=True)


def connect():
    import psycopg

    return psycopg.connect(**database_settings(), autocommit=True)


_schema_ready = False


def _users_table(connection):
    global _schema_ready
    if not _schema_ready:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS users (username TEXT PRIMARY KEY, password_hash TEXT NOT NULL)"
        )
        _schema_ready = True


def find_user(username):
    if database_settings() is None:
        return users.get(username)
    with connect() as connection:
        _users_table(connection)
        row = connection.execute("SELECT password_hash FROM users WHERE username = %s", (username,)).fetchone()
        return row[0] if row else None


def add_user(username, password_hash):
    """Store a new user; False if the name is taken."""
    if database_settings() is None:
        if username in users:
            return False
        users[username] = password_hash
        return True
    with connect() as connection:
        _users_table(connection)
        row = connection.execute(
            "INSERT INTO users (username, password_hash) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING username",
            (username, password_hash),
        ).fetchone()
        return row is not None


# Reported by /healthz so a deploy can confirm which build is serving.
APP_VERSION = "2"


@app.route('/healthz', methods=['GET'])
def healthz():
    # Keep liveness probes independent of Aurora and Valkey. A dependency query
    # every health-check interval can keep a serverless database from pausing.
    return jsonify({"status": "ok", "version": APP_VERSION}), 200


@app.route('/readyz', methods=['GET'])
def readyz():
    """Check dependencies on demand; this endpoint may wake a paused database."""
    body = {"status": "ok", "version": APP_VERSION}
    if database_settings() is not None:
        try:
            with connect() as connection:
                connection.execute("SELECT 1").fetchone()
        except Exception:
            return jsonify({"status": "unavailable", "database": "unreachable"}), 503
        body["database"] = "ok"
    client = cache()
    if client is not None:
        try:
            client.ping()
        except Exception:
            return jsonify({"status": "unavailable", "cache": "unreachable"}), 503
        body["cache"] = "ok"
    return jsonify(body), 200


@app.route('/visits', methods=['POST'])
def visits():
    """Count visits in the cache; 503 without one."""
    client = cache()
    if client is None:
        return jsonify({"message": "No cache is configured."}), 503
    return jsonify({"visits": client.incr("visits")}), 200


@app.route('/jobs/processed', methods=['GET'])
def jobs_processed():
    """How many jobs the worker has recorded in the cache."""
    client = cache()
    if client is None:
        return jsonify({"message": "No cache is configured."}), 503
    return jsonify({"processed": int(client.get("jobs:processed") or 0)}), 200

@app.route('/signup', methods=['POST'])
def signup():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"message": "Send a JSON object with username and password."}), 400
    username = body.get('username')
    password = body.get('password')
    if not isinstance(username, str) or not 1 <= len(username.strip()) <= 64:
        return jsonify({"message": "Username must be 1 to 64 characters."}), 400
    if not isinstance(password, str) or not 1 <= len(password) <= 128:
        return jsonify({"message": "Password must be 1 to 128 characters."}), 400
    username = username.strip()
    if not add_user(username, generate_password_hash(password)):
        return jsonify({"message": "User already exists!"}), 400
    return jsonify({"message": "User created successfully!"}), 201

@app.route('/login', methods=['POST'])
def login():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"message": "Send a JSON object with username and password."}), 400
    username = body.get('username')
    password = body.get('password')
    if not isinstance(username, str) or not isinstance(password, str):
        return jsonify({"message": "Username and password are required."}), 400
    username = username.strip()
    if not 1 <= len(username) <= 64 or not 1 <= len(password) <= 128:
        return jsonify({"message": "Username or password is invalid."}), 400
    stored = find_user(username)
    if stored is None or not check_password_hash(stored, password):
        return jsonify({"message": "Invalid credentials!"}), 401
    return jsonify({"message": "Login successful!"}), 200

@app.route('/jobs', methods=['POST'])
def enqueue_job():
    """Queue background work for the worker DavDeploy's worker blueprint runs beside this app."""
    queue_url = os.environ.get("QUEUE_URL")
    if not queue_url:
        return jsonify({"message": "Background jobs are not configured."}), 503
    body = request.get_json(silent=True) or {}
    message = body.get("message")
    if not isinstance(message, str) or not message or len(message) > 1000:
        return jsonify({"message": "Send a JSON body with a message of up to 1000 characters."}), 400
    sent = aws_client("sqs").send_message(QueueUrl=queue_url, MessageBody=json.dumps({"message": message}))
    return jsonify({"job_id": sent["MessageId"]}), 202

@app.route('/encourage', methods=['POST'])
def encourage():
    """Return Polly audio to the caller without writing into the container image."""
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"message": "Send a JSON object with an optional message."}), 400
    message = body.get("message", "Great job! Keep it up!")
    if not isinstance(message, str) or not 1 <= len(message.strip()) <= 200:
        return jsonify({"message": "Message must be 1 to 200 characters."}), 400
    audio = synthesize_speech(message.strip())
    return Response(
        audio,
        mimetype="audio/mpeg",
        headers={"Cache-Control": "no-store", "Content-Disposition": 'inline; filename="encouragement.mp3"'},
    )

if __name__ == '__main__':
    app.run(debug=False)
