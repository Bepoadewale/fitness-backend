import json
import hashlib
import os
import uuid
from datetime import datetime, timezone
from functools import wraps

from flask import Flask, Response, g, jsonify, request
from werkzeug.security import generate_password_hash, check_password_hash
from services.aws_client import client as aws_client
from services.cognito_auth import authenticated_subject, settings as cognito_settings
from services import container_workload_store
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


def _durable_database_configured():
    try:
        return database_settings() is not None
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return False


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
_USAGE_LIMIT_SCRIPT = """
local user_count = redis.call('INCR', KEYS[1])
if user_count == 1 then redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3])) end
if user_count > tonumber(ARGV[1]) then
  redis.call('DECR', KEYS[1])
  return 0
end
local total_count = redis.call('INCR', KEYS[2])
if total_count == 1 then redis.call('EXPIRE', KEYS[2], tonumber(ARGV[4])) end
if total_count > tonumber(ARGV[2]) then
  redis.call('DECR', KEYS[1])
  redis.call('DECR', KEYS[2])
  return -1
end
return 1
"""


def _current_user(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if cognito_settings() is None:
            return jsonify({"message": "Sign-in is not configured for this workload."}), 503
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        subject = authenticated_subject(token if scheme.lower() == "bearer" else None)
        if subject is None:
            return jsonify({"message": "A valid sign-in token is required."}), 401
        g.user_subject = subject
        return view(*args, **kwargs)
    return wrapped


def _cognito_error_code(error):
    response = getattr(error, "response", None)
    detail = response.get("Error") if isinstance(response, dict) else None
    code = detail.get("Code") if isinstance(detail, dict) else None
    return code if isinstance(code, str) else None


def _usage_budget(action, identity, per_window_limit, total_window_limit, per_window_seconds, total_window_seconds):
    """Atomically enforce per-identity and app-wide limits in the shared cache."""
    client = cache()
    if client is None:
        return None
    now = int(datetime.now(timezone.utc).timestamp())
    identity_digest = hashlib.sha256(identity.encode()).hexdigest()
    identity_key = f"fitness:limits:{action}:identity:{identity_digest}:{now // per_window_seconds}"
    total_key = f"fitness:limits:{action}:total:{now // total_window_seconds}"
    return int(client.eval(
        _USAGE_LIMIT_SCRIPT, 2, identity_key, total_key, per_window_limit, total_window_limit,
        per_window_seconds + 60, total_window_seconds + 60,
    ))


def _polly_budget(user_subject):
    """Five requests per user per minute and at most 100 requests for the whole app per UTC day."""
    return _usage_budget("polly", user_subject, 5, 100, 60, 86400)


def _usage_limit_response(allowance, action):
    if allowance is None:
        return jsonify({"message": f"{action} needs the configured usage-control cache."}), 503
    if allowance <= 0:
        return jsonify({"message": f"The {action} usage limit has been reached."}), 429
    return None


def _auth_budget_response(action, identity, per_limit, total_limit, per_window, total_window, display_action):
    try:
        allowance = _usage_budget(action, identity, per_limit, total_limit, per_window, total_window)
    except Exception:
        allowance = None
    return _usage_limit_response(allowance, display_action)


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
@_current_user
def visits():
    """Count visits in the cache; 503 without one."""
    limited = _auth_budget_response("visits", g.user_subject, 100, 1000, 60, 86400, "Visit")
    if limited is not None:
        return limited
    client = cache()
    if client is None:
        return jsonify({"message": "No cache is configured."}), 503
    return jsonify({"visits": client.incr("visits")}), 200


@app.route('/jobs/processed', methods=['GET'])
@_current_user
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
    cognito = cognito_settings()
    if cognito is not None:
        if "@" not in username or len(password) < 8:
            return jsonify({"message": "Use a valid email address and a password of at least 8 characters."}), 400
        limited = _auth_budget_response("signup", username.lower(), 3, 20, 86400, 86400, "Sign-up")
        if limited is not None:
            return limited
        try:
            aws_client("cognito-idp").sign_up(
                ClientId=cognito[1], Username=username, Password=password,
                UserAttributes=[{"Name": "email", "Value": username}],
            )
        except Exception as error:
            code = _cognito_error_code(error)
            if code == "InvalidPasswordException":
                return jsonify({"message": "Password does not meet the sign-in policy."}), 400
            if code != "UsernameExistsException":
                return jsonify({"message": "Sign-up is temporarily unavailable."}), 503
            # Keep duplicate-user responses indistinguishable from successful sign-up.
        return jsonify({"message": "If sign-up succeeded, check your email for a confirmation code."}), 202
    if os.environ.get("FITNESS_ALLOW_LOCAL_AUTH") != "true":
        return jsonify({"message": "Sign-in is not configured for this workload."}), 503
    if not add_user(username, generate_password_hash(password)):
        return jsonify({"message": "User already exists!"}), 400
    return jsonify({"message": "User created successfully!"}), 201


@app.route('/confirm-signup', methods=['POST'])
def confirm_signup():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"message": "Send a JSON object with email and confirmation code."}), 400
    username, code = body.get("username"), body.get("code")
    cognito = cognito_settings()
    if cognito is None:
        return jsonify({"message": "Sign-in is not configured for this workload."}), 503
    if not isinstance(username, str) or not isinstance(code, str) or not (1 <= len(code) <= 16):
        return jsonify({"message": "Email and confirmation code are required."}), 400
    limited = _auth_budget_response("confirm", username.strip().lower(), 5, 50, 3600, 86400,
                                    "Confirmation")
    if limited is not None:
        return limited
    try:
        aws_client("cognito-idp").confirm_sign_up(ClientId=cognito[1], Username=username.strip(),
                                                   ConfirmationCode=code)
    except Exception as error:
        if _cognito_error_code(error) in {"CodeMismatchException", "ExpiredCodeException", "UserNotFoundException"}:
            return jsonify({"message": "Unable to confirm sign-up; check the email and code."}), 400
        return jsonify({"message": "Sign-up confirmation is temporarily unavailable."}), 503
    return jsonify({"message": "Sign-up confirmed."}), 200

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
    cognito = cognito_settings()
    if cognito is not None:
        limited = _auth_budget_response("login", username.lower(), 10, 500, 60, 86400, "Sign-in")
        if limited is not None:
            return limited
        try:
            result = aws_client("cognito-idp").initiate_auth(
                ClientId=cognito[1], AuthFlow="USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": username, "PASSWORD": password},
            )
        except Exception as error:
            code = _cognito_error_code(error)
            if code in {"NotAuthorizedException", "UserNotFoundException", "UserNotConfirmedException"}:
                return jsonify({"message": "Invalid credentials or unconfirmed sign-up."}), 401
            return jsonify({"message": "Sign-in is temporarily unavailable."}), 503
        tokens = result.get("AuthenticationResult", {})
        access_token = tokens.get("AccessToken")
        if not isinstance(access_token, str):
            return jsonify({"message": "Complete the additional sign-in challenge."}), 401
        return jsonify({"access_token": access_token, "token_type": "Bearer",
                        "expires_in": tokens.get("ExpiresIn", 3600)}), 200
    if os.environ.get("FITNESS_ALLOW_LOCAL_AUTH") != "true":
        return jsonify({"message": "Sign-in is not configured for this workload."}), 503
    stored = find_user(username)
    if stored is None or not check_password_hash(stored, password):
        return jsonify({"message": "Invalid credentials!"}), 401
    return jsonify({"message": "Login successful!"}), 200

@app.route('/jobs', methods=['POST'])
@_current_user
def enqueue_job():
    """Persist an idempotent job before sending its small reference to SQS."""
    queue_url = os.environ.get("QUEUE_URL")
    if not queue_url or not _durable_database_configured():
        return jsonify({"message": "Durable background jobs are not configured."}), 503
    limited = _auth_budget_response("jobs", g.user_subject, 20, 500, 60, 86400, "Background job")
    if limited is not None:
        return limited
    idempotency_key = request.headers.get("Idempotency-Key", "").strip()
    if not 1 <= len(idempotency_key) <= 128 or any(ord(char) < 33 or ord(char) > 126 for char in idempotency_key):
        return jsonify({"message": "Send a printable Idempotency-Key of up to 128 characters."}), 400
    body = request.get_json(silent=True) or {}
    message = body.get("message")
    if not isinstance(message, str) or not message or len(message) > 1000:
        return jsonify({"message": "Send a JSON body with a message of up to 1000 characters."}), 400
    fail_once = body.get("simulate_worker_exit_once", False)
    if type(fail_once) is not bool:
        return jsonify({"message": "simulate_worker_exit_once must be a boolean."}), 400
    if fail_once and os.environ.get("DAVDEPLOY_WORKLOAD_TEST_FAILURES_ENABLED") != "true":
        return jsonify({"message": "Controlled worker failure is disabled."}), 400
    try:
        job_id, status, created = container_workload_store.enqueue_job(
            g.user_subject, idempotency_key, message, fail_once=fail_once,
        )
    except container_workload_store.IdempotencyConflict as error:
        return jsonify({"message": str(error)}), 409
    except Exception:
        return jsonify({"message": "The job could not be stored or queued."}), 503
    return jsonify({"job_id": job_id, "status": status}), 202 if created else 200


@app.route('/jobs/<job_id>', methods=['GET'])
@_current_user
def get_job(job_id):
    """Read only the authenticated user's durable job result."""
    try:
        job_id = str(uuid.UUID(job_id))
    except (ValueError, TypeError, AttributeError):
        return jsonify({"message": "Job not found."}), 404
    try:
        job = container_workload_store.get_job(g.user_subject, job_id)
    except Exception:
        return jsonify({"message": "Job status is temporarily unavailable."}), 503
    return (jsonify(job), 200) if job is not None else (jsonify({"message": "Job not found."}), 404)


@app.route('/uploads', methods=['POST'])
@_current_user
def create_upload():
    """Store a small authenticated object in the plan's private bucket."""
    if not _durable_database_configured() or not os.environ.get("UPLOADS_BUCKET_NAME"):
        return jsonify({"message": "Private uploads are not configured."}), 503
    idempotency_key = request.headers.get("Idempotency-Key", "").strip()
    if not 1 <= len(idempotency_key) <= 128 or any(ord(char) < 33 or ord(char) > 126 for char in idempotency_key):
        return jsonify({"message": "Send a printable Idempotency-Key of up to 128 characters."}), 400
    limited = _auth_budget_response("uploads", g.user_subject, 5, 100, 60, 86400, "Upload")
    if limited is not None:
        return limited
    payload = request.get_data(cache=False)
    if not payload:
        return jsonify({"message": "Upload content cannot be empty."}), 400
    content_type = request.mimetype or "application/octet-stream"
    try:
        upload_id, created = container_workload_store.put_upload(
            g.user_subject, idempotency_key, payload, content_type,
        )
    except container_workload_store.IdempotencyConflict as error:
        return jsonify({"message": str(error)}), 409
    except Exception:
        return jsonify({"message": "The private upload could not be stored."}), 503
    return jsonify({"upload_id": upload_id}), 201 if created else 200


@app.route('/uploads/<upload_id>', methods=['GET'])
@_current_user
def get_upload(upload_id):
    """Read a private object only through its owning authenticated identity."""
    try:
        upload_id = str(uuid.UUID(upload_id))
        result = container_workload_store.get_upload(g.user_subject, upload_id)
    except (ValueError, TypeError, AttributeError):
        result = None
    except Exception:
        return jsonify({"message": "The private upload is temporarily unavailable."}), 503
    if result is None:
        return jsonify({"message": "Upload not found."}), 404
    payload, content_type = result
    return Response(payload, mimetype=content_type, headers={
        "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff",
    })


@app.route('/uploads/<upload_id>', methods=['DELETE'])
@_current_user
def delete_upload(upload_id):
    """Delete only an object owned by the authenticated identity."""
    try:
        upload_id = str(uuid.UUID(upload_id))
        deleted = container_workload_store.delete_upload(g.user_subject, upload_id)
    except (ValueError, TypeError, AttributeError):
        deleted = False
    except Exception:
        return jsonify({"message": "The private upload could not be deleted."}), 503
    return (jsonify({"deleted": True}), 200) if deleted else (jsonify({"message": "Upload not found."}), 404)

@app.route('/encourage', methods=['POST'])
@_current_user
def encourage():
    """Return Polly audio to the caller without writing into the container image."""
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"message": "Send a JSON object with an optional message."}), 400
    message = body.get("message", "Great job! Keep it up!")
    if not isinstance(message, str) or not 1 <= len(message.strip()) <= 200:
        return jsonify({"message": "Message must be 1 to 200 characters."}), 400
    try:
        allowance = _polly_budget(g.user_subject)
    except Exception:
        allowance = None
    if allowance is None:
        return jsonify({"message": "Spoken encouragement needs the configured usage-control cache."}), 503
    if allowance == 0:
        return jsonify({"message": "This account has reached its short-term speech limit."}), 429
    if allowance < 0:
        return jsonify({"message": "The app has reached its daily speech limit."}), 429
    audio = synthesize_speech(message.strip())
    return Response(
        audio,
        mimetype="audio/mpeg",
        headers={"Cache-Control": "no-store", "Content-Disposition": 'inline; filename="encouragement.mp3"'},
    )

if __name__ == '__main__':
    app.run(debug=False)
