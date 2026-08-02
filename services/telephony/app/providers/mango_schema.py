from pydantic import BaseModel


class MangoSignedFormRequest(BaseModel):
   vpbx_api_key: str
   sign: str
   raw_json: str