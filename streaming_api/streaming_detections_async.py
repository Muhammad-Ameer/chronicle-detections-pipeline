import requests
import asyncio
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
headers = {}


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
    session = AuthorizedSession(credentials)
    headers.update({
        "Authorization": f"Bearer {session.credentials.token}"
    })
    return session


async def stream_legacy_detections(continuation_time=None):
    """
    Fetch all available Chronicle legacy detections in one go from the stream
    until the server closes the connection.
    """
    detection_count = 0
    detections = []
    url = f"{BASE_URL}/legacy:legacyStreamDetectionAlerts"
    payload = {}

    # The 'pageStartTime' acts as your continuation token for when to start the fetch
    if continuation_time:
        payload["pageStartTime"] = continuation_time

    delimiter = b'\r\n'
    request_timeout = aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(headers=headers) as session:
        async with session.post(url, json=payload, timeout=request_timeout) as resp:
            if resp.status != 200:
                error_text = await resp.text()
                raise Exception(error_text)

            self.logger.info("Starting to fetch detections from stream...")
            last_message_time = time.time()
            buffer = b''
            try:
                async for chunk in resp.content.iter_chunks():
                    if time.time() - last_message_time > 120:
                        print("Stream idle timeout reached — closing connection.")
                        break

                    buffer += chunk[0]
                    while delimiter in buffer:
                        line_end_index = buffer.find(delimiter)
                        line_bytes = buffer[:line_end_index]
                        buffer = buffer[line_end_index + len(delimiter):]
                        if not line_bytes:
                            continue

                        line = line_bytes.decode('utf-8')

                        # Parse the JSON object within each line
                        try:
                            json_string = "{" + line.split("{", 1)[1].rsplit("}", 1)[0] + "}"
                            batch = json.loads(json_string)
                        except Exception as parse_err:
                            print(f"Failed to parse line: {parse_err}")
                            continue

                        last_message_time = time.time()

                        if "error" in batch:
                            print(f"Stream returned error: {json.dumps(batch['error'])}")
                            break

                        if "heartbeat" in batch:
                            print("Heartbeat received — keeping stream alive.")
                            continue

                        detections.extend(batch.get("detections", []))
                        detection_count += len(detections)
                        if not detections:
                            print("Detection batch received with no detections.")
                            continue

            except asyncio.TimeoutError:
                print("Stream read timeout reached — closing connection.")

            except Exception as e:
                print(f"An error occurred while reading the stream: {str(e)}")

            finally:
                await resp.release()
                print("Stream closed cleanly.")

    print(f"Total detections fetched from stream: {detection_count}")
    if detection_count == 0:
        print("No detections found from the stream.")

    return detections


async def main():
    get_authenticated_session()
    await stream_legacy_detections("2025-10-16T00:00:00Z")


if __name__ == "__main__":
    asyncio.run(main())
