# client.py
import socket
import ipaddress


wantsConnection = True

try:
    IpAdress = str(ipaddress.IPv4Address(input("Enter IP Address: ")))
except ipaddress.AddressValueError:
    print("Error: Invalid IPv4 address.")
    exit()

try:
    port = int(input("Enter the Port Number: "))
except ValueError:
    print("Error: Port must be a valid number.")
    exit()


if port < 1 or port > 65535:
    print("Error: Port must be between 1 and 65535.")
    exit()

Socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

if (not(Socket.connect_ex((IpAdress,port)))):
    print("Connection Successful")
    while(wantsConnection):
        server_message = input("~Enter message: ")
        Socket.sendall(server_message.encode("utf-8"))
        serverResponse = Socket.recv(1024).decode("utf-8")
        print("Server: "+serverResponse)
        if serverResponse == "Connection closed.":
            wantsConnection = False

else:
    print("Connection Failed")

Socket.close()