from fastapi import FastAPI
from asterisk_ami import originate_call

app = FastAPI()

@app.post("/call")
def make_call(phone: str):
    response = originate_call(phone)
    return {
        "status": "initiated",
        "phone": phone,
        "ami_response": response
    }
