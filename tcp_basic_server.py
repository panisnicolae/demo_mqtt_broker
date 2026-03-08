import socket

IP_ADDR = "127.0.0.1"
PORT = 5000

s_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s_server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s_server.bind((IP_ADDR, PORT))
s_server.listen(1)

print("Asteapta conectare client")
s_conn, client_addr = s_server.accept()
print("S-a conectat clientul cu adresa", client_addr)

while True:
    data = s_conn.recv(512)
    if not data:
        print("Clientul s-a deconectat")
        break
    print("Am receptionat <", data.decode(), ">")
    s_conn.sendall(b"Echo: " + data)
