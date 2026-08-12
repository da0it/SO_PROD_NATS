import json

    # HTTP request to Mango API
def send_ticket(self, recording_id: str) -> dict:

    if json.dumps([recording_id]):
        payload = {
            "recording_id": json.dumps([recording_id], ensure_ascii=False)
        }

    signed_payload = mango_provider.mango_sign_payload(payload)

    with httpx.Client(transport=transport, timeout=20) as client:  
        response=client.post(
            mango_provider.vpbx_transcripts_url,
            signed_payload
        )

        response.raise_for_status()
        return response.json()