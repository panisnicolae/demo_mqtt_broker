import socket

SERVER_IP_ADDR = "127.0.0.1"
SERVER_PORT = 5000

s_client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s_client.connect((SERVER_IP_ADDR, SERVER_PORT))

s_client.sendall(b"Salut")

data = s_client.recv(1024)
print("Am receptionat: <", data.decode(), ">")
s_client.close()
