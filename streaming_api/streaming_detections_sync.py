import requests
import json
import time
from google.oauth2 import service_account
from google.auth.transport.requests import AuthorizedSession

SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]
client_email = "CLIENT_EMAIL"
private_key = "PRIVATE_KEY"
PROJECT = "PROJECT_ID"
LOCATION = "CHRONICLE_REGION"
INSTANCE = "CHRONICLE_INSTANCE_ID"
REGIONAL_URL = f"https://{LOCATION}-rep.googleapis.com"

BASE_URL = f"{REGIONAL_URL}/v1alpha/projects/{PROJECT}/locations/{LOCATION}/instances/{INSTANCE}"
HEARTBEAT_KEY = "heartbeat"
STREAM_IDLE_TIMEOUT = 300  # 5 minutes
MAX_BATCHES = 1
custom_detections = []
curated_detections = []


def get_authenticated_session():
    creds = {
        "type": "service_account",
        "private_key": private_key,
        "client_email": client_email,
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs"
    }
    credentials = service_account.Credentials.from_service_account_info(
        creds, scopes=SCOPES
    )
    return AuthorizedSession(credentials)


def stream_legacy_detections(session, continuation_time=None, output_file="raw_stream.json"):
    """
    Fetch all available Chronicle legacy detections in one go from the stream
    until the server closes the connection.
    """
    url = f"{BASE_URL}/legacy:legacyStreamDetectionAlerts"
    payload = {}

    # The 'pageStartTime' acts as your continuation token for when to start the fetch
    if continuation_time:
        payload["pageStartTime"] = continuation_time

    # Use a timeout to ensure the request doesn't hang indefinitely if the server stops responding
    try:
        with session.post(url, json=payload, stream=True, timeout=120) as resp:
            print("Status:", resp.status_code)
            if resp.status_code != 200:
                print("Error:", resp.text)
                return

            print("Starting fetch...")

            if resp.encoding is None:
                resp.encoding = 'utf-8'

            last_message_time = time.time()
            detection_batches_received = 0

            # Use a robust try/except to handle the expected stream closure error
            try:
                for line in resp.iter_lines(decode_unicode=True, delimiter="\r\n"):
                    # If idle too long, close connection
                    if time.time() - last_message_time > STREAM_IDLE_TIMEOUT:
                        print("[INFO] Stream idle timeout reached — closing connection.")
                        break

                    if not line:
                        continue

                    # Parse the JSON object within each line
                    try:
                        json_string = "{" + line.split("{", 1)[1].rsplit("}", 1)[0] + "}"
                        batch = json.loads(json_string)
                    except Exception as parse_err:
                        print(f"[WARN] Failed to parse line: {parse_err}")
                        continue

                    last_message_time = time.time()

                    # Handle errors
                    if "error" in batch:
                        print(f"[ERROR] Stream returned error: {json.dumps(batch['error'], indent=2)}")
                        break

                    # Handle heartbeat
                    if HEARTBEAT_KEY in batch:
                        print("[DEBUG] Heartbeat received — keeping stream alive.")
                        continue

                    # Extract detections
                    detections = batch.get("detections", [])
                    if not detections:
                        print("[DEBUG] Detection batch received with no detections.")
                        continue

                        # Split custom & curated
                    for detection in detections:
                        dtype = detection.get("type", "").upper()
                        if dtype == "RULE_DETECTION":
                            custom_detections.append(detection)
                        elif dtype == "GCTI_FINDING":
                            curated_detections.append(detection)

                    detection_batches_received += 1

                    # Close the connection after collecting N detection batches
                    if detection_batches_received >= MAX_BATCHES:
                        print(f"[INFO] Collected {detection_batches_received} batch(es). Closing stream.")
                        break
            finally:
                resp.close()
                print("[INFO] Stream closed cleanly.")

            # Save detections to file
            with open(output_file, "w") as f:
                json.dump({
                    "custom_detections": custom_detections,
                    "curated_detections": curated_detections
                }, f, indent=4)

    # This handles errors establishing the initial connection
    except requests.exceptions.RequestException as e:
        print(f"An error occurred during the initial request: {e}")


def main():
    session = get_authenticated_session()
    stream_legacy_detections(session, "2025-10-16T00:00:00Z")


if __name__ == "__main__":
    main()
