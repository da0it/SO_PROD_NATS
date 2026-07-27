from fastapi import HTTPException
from hashlib import sha256
import hmac

class MangoProvider():
    def __init__(self, VPBX_API_KEY = None, VPBX_API_SALT = None ):
        self.vpbx_api_key = VPBX_API_KEY
        self.vpbx_api_salt = VPBX_API_SALT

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