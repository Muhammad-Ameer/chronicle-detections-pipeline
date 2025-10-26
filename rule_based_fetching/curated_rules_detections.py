import json
from google.oauth2 import service_account
from google.auth.transport.requests import AuthorizedSession


class ChronicleSecurity:
    def __init__(self, project_id, location, instance_id, private_key, client_email, base_url):
        self.project_id = project_id
        self.location = location
        self.instance_id = instance_id
        self.client_email = client_email
        self.private_key = private_key
        self.base_endpoint = base_url
        self.base_url = f"{self.base_endpoint}/v1alpha"

        self.credentials = {
            "type": "service_account",
            "private_key": self.private_key,
            "client_email": self.client_email,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs"
        }

        self.scopes = ["https://www.googleapis.com/auth/cloud-platform"]
        self.creds = service_account.Credentials.from_service_account_info(self.credentials, scopes=self.scopes)
        self.session = AuthorizedSession(self.creds)

    def list_rules(self):
        rules = []
        url = f"{self.base_url}/projects/{self.project_id}/locations/{self.location}/instances/{self.instance_id}/curatedRules"
        response = self.session.get(url)
        response.raise_for_status()
        data = response.json()
        rules.extend(data.get("curatedRules", []))
        next_page_token = data.get("nextPageToken")
        while next_page_token:
            params = {"pageToken": next_page_token}
            response = self.session.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            rules.extend(data.get("curatedRules", []))
            next_page_token = data.get("nextPageToken")
        return rules

    def get_detections(self, rule_id, max_results=1000):
        url = (
            f"{self.base_url}/projects/{self.project_id}/locations/{self.location}"
            f"/instances/{self.instance_id}/legacy:legacySearchCuratedDetections"
        )
        params = {
            "ruleId": rule_id,
            "pageSize": max_results
        }
        response = self.session.get(url, params=params)
        response.raise_for_status()
        return response.json().get("detections", [])


def main():
    # Take inputs from user
    json_path = input("Enter path to service account JSON file: ").strip()

    # Load credentials from service account JSON
    with open(json_path, "r") as f:
        creds = json.load(f)

    project_id = creds.get("project_id")
    client_email = creds.get("client_email")
    private_key = creds.get("private_key", "").replace("\\n", "\n")
    location = creds.get("region")
    instance_id = creds.get("instance_id")
    base_url = input("Enter Chronicle API base URL").strip()

    if not project_id or not client_email or not private_key:
        print("Missing required fields in service account JSON (project_id, client_email, private_key).")
        return

    chronicle = ChronicleSecurity(
        project_id=project_id,
        location=location,
        instance_id=instance_id,
        private_key=private_key,
        client_email=client_email,
        base_url=base_url
    )

    try:
        rules = chronicle.list_rules()
        print(f"Got {len(rules)} rules.")

        all_detections = []
        for rule in selected_rules:
            rule_name = rule.get("name")
            rule_id = rule_name.split("/")[-1]
            detections = chronicle.get_detections(rule_id, max_results=10)
            all_detections.extend(detections)

        output_path = "chronicle_curated_detections.json"
        with open(output_path, "w") as f:
            json.dump(all_detections, f, indent=4)
        print(f"Detections saved to {output_path}")

    except Exception as e:
        print(f"Error: {e.response.text if hasattr(e, 'response') else str(e)}")


if __name__ == "__main__":
    main()
