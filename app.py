from flask import Flask, request, jsonify
from werkzeug.security import generate_password_hash, check_password_hash
from services.voice_service import synthesize_speech

app = Flask(__name__)

# Dummy in-memory database
users = {}

@app.route('/healthz', methods=['GET'])
def healthz():
    return jsonify({"status": "ok"}), 200

@app.route('/signup', methods=['POST'])
def signup():
    username = request.json['username']
    password = request.json['password']
    if username in users:
        return jsonify({"message": "User already exists!"}), 400
    hashed_password = generate_password_hash(password)
    users[username] = hashed_password
    return jsonify({"message": "User created successfully!"}), 201

@app.route('/login', methods=['POST'])
def login():
    username = request.json['username']
    password = request.json['password']
    if username not in users or not check_password_hash(users[username], password):
        return jsonify({"message": "Invalid credentials!"}), 401
    return jsonify({"message": "Login successful!"}), 200

@app.route('/encourage', methods=['GET'])
def encourage():
    # Get encouragement message from Polly
    message = "Great job! Keep it up!"
    synthesize_speech(message)
    return jsonify({"message": "Encouragement sent to user!"}), 200

if __name__ == '__main__':
    app.run(debug=True)