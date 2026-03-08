import time

from server import MQTTBroker

if __name__ == "__main__":
    broker = MQTTBroker(host="0.0.0.0", port=1883)
    broker.start_server()

    print("MQTT Broker running... CTRL+C to stop")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping broker...")
        broker.stop_server()
