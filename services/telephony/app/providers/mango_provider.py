from typing import Any
from fastapi import HTTPException
from hashlib import sha256
import hmac, json
from services.telephony.app.providers.mango_schema import MangoSignedFormRequest

class MangoProvider():
    def __init__(self, VPBX_API_KEY = None, VPBX_API_SALT = None, VPBX_TRANSCRIPTS_URL = None ):
        self.vpbx_api_key = VPBX_API_KEY
        self.vpbx_api_salt = VPBX_API_SALT
        self.vpbx_transcripts_url = VPBX_TRANSCRIPTS_URL

    def mango_validate_request(self, vpbx_api_key, sign, raw_json) -> str:
        expected_key = self.vpbx_api_key
        salt = self.vpbx_api_salt

        if not expected_key or not salt:
            raise HTTPException(status_code=500, detail="Mango API credentials are not configured")

        if vpbx_api_key != expected_key:
            raise HTTPException(status_code=403, detail="Wrong API key. Rejected")
        
        expected_sign = sha256(
            f"{vpbx_api_key}{raw_json}{salt}".encode("utf-8")
        ).hexdigest()

        if not hmac.compare_digest(expected_sign, sign):
            raise HTTPException(status_code=403, detail="Wrong Sign. Rejected")
        
        return raw_json
    
    def mango_sign_payload(self, payload: dict[str, Any]) -> MangoSignedFormRequest:
        if not self.vpbx_api_key or not self.vpbx_api_salt:
            raise HTTPException(status_code=500, detail="Mango API credentials are not configured")
        
        raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        sign = sha256(f"{self.vpbx_api_key}{raw_json}{self.vpbx_api_salt}".encode("utf-8")).hexdigest()

        signed_request = MangoSignedFormRequest(vpbx_api_key=self.vpbx_api_key,
                                        sign=sign,
                                        raw_json=raw_json)
        
        return signed_request