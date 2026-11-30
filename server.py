# CECS 327 - Assignment 8
# TCP server: recognize the three supported IoT queries.
# Database calculations will be added in the next step.
import socket

SERVER_IP = "0.0.0.0"
PORT = 50000

MOISTURE_QUERY = (
    "What is the average moisture inside our kitchen fridges "
    "in the past hours, week and month?"
)
WATER_QUERY = (
    "What is the average water consumption per cycle across our smart "
    "dishwashers in the past hour, week and month?"
)
ELECTRICITY_QUERY = (
    "Which house consumed more electricity in the past 24 hours, and by how much?"
)

UNSUPPORTED_RESPONSE = (
    "Sorry, this query cannot be processed. "
    "Please try one of the supported queries."
)


def normalize_query(message):
    """Ignore case and extra whitespace, but not change the meaning."""
    return " ".join(message.strip().casefold().split())


def average_fridge_moisture():
    # TODO: Query both houses and compute hour/week/month moisture averages.
    return "Moisture query recognized. Database calculations are not connected yet."


def average_dishwasher_water():
    # TODO: Query both houses and compute water usage per wash cycle.
    return "Water consumption query recognized. Database calculations are not connected yet."


def compare_house_electricity():
    # TODO: Query both houses, calculate energy, and compare their totals.
    return "Electricity comparison query recognized. Database calculations are not connected yet."


def handle_query(message):
    query = normalize_query(message)
    if query == normalize_query(MOISTURE_QUERY):
        return average_fridge_moisture()
    elif query == normalize_query(WATER_QUERY):
        return average_dishwasher_water()
    elif query == normalize_query(ELECTRICITY_QUERY):
        return compare_house_electricity()
    return UNSUPPORTED_RESPONSE


def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as myTCPSocket:
        myTCPSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        myTCPSocket.bind((SERVER_IP, PORT))
        myTCPSocket.listen(5)
        print(f"Listening on port: {PORT}")

        while True:
            clientSocket, clientAddress = myTCPSocket.accept()
            print(f"~User Connected: {clientAddress}")
            with clientSocket:
                while True:
                    data = clientSocket.recv(4096)
                    if not data:
                        print("Client disconnected.")
                        break
                    message = data.decode("utf-8").strip()
                    print(f"Received: {message}")
                    if normalize_query(message) == "exit":
                        response = "Connection closed."
                        clientSocket.sendall(response.encode("utf-8"))
                        break
                    response = handle_query(message)
                    clientSocket.sendall(response.encode("utf-8"))


if __name__ == "__main__":
    main()