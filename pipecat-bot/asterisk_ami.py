import socket

AMI_HOST = "127.0.0.1"
AMI_PORT = 5038
AMI_USER = "pipecat"
AMI_SECRET = "strongpassword"

def originate_call(phone: str):
    s = socket.socket()
    s.connect((AMI_HOST, AMI_PORT))
    s.recv(4096)

    s.send(
        f"Action: Login\r\n"
        f"Username: {AMI_USER}\r\n"
        f"Secret: {AMI_SECRET}\r\n\r\n".encode()
    )
    s.recv(4096)

    s.send(
        f"Action: Originate\r\n"
        f"Channel: PJSIP/{phone}@ippbx-endpoint\r\n"
        f"Context: outbound-bot\r\n"
        f"Exten: {phone}\r\n"
        f"Priority: 1\r\n"
        f"Async: true\r\n\r\n".encode()
    )

    resp = s.recv(4096).decode()
    s.close()
    return resp