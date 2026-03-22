import time
import random
from datetime import datetime,timezone
from azure.iot.device import IoTHubDeviceClient, Message
import json
from dotenv import load_dotenv
import os
load_dotenv(override=True)

connection_strings = os.getenv("connection_string")


class JCBDeviceSimulator:
    
    def __init__(self, connection_strings,machine_id):
        self.client = IoTHubDeviceClient.create_from_connection_string(connection_strings)
        self.machine_id=machine_id
    
    def connect(self):
        self.client.connect()
        print("Connected to IoT Hub")
    
    def generate_sensor_data(self):
        data={
        "machine_id": self.machine_id,
        "timestamp":datetime.now(timezone.utc).isoformat(),
        "vibration":round(random.uniform(1.0,10.0),2),
        "temperature":round(random.uniform(60.0,120.0),2),
        "strain":round(random.uniform(100.0,400.0),2)
       }

        return data
    
    def send_message(self, data):
        
        message=Message(json.dumps(data))
        message.content_type="application/json"
        message.content_encoding="utf-8"
        self.client.send_message(message)
        print(f"sent:{data}")

    def run(self):
      try:
        while True:
            data = self.generate_sensor_data()
            self.send_message(data)
            time.sleep(1)

      except KeyboardInterrupt:
        print("Stopping simulator...")

      finally:
        self.client.disconnect()
        print("Disconnected cleanly")

        
    
    def disconnect(self):
        self.client.disconnect()

def main():
    simulator = JCBDeviceSimulator(connection_strings, "JCB_001")
    simulator.connect()
    simulator.run()

if __name__ == "__main__":
    main()

    

