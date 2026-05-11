import requests
import random
from datetime import datetime
import time

for i in range (1,10):
    temp=round(random.normalvariate(23,3),1)
    response_t=requests.post(
        "http://localhost:8080/api/measurements",
        json={
            "sensor_id":1,
            "value":temp,
            "timestamp": datetime.now().isoformat()
        }
    
    )
    hum=round(random.normalvariate(65,7),1)
    response_h=requests.post(
        "http://localhost:8080/api/measurements",
        json={
            "sensor_id":2,
            "value":hum,
            "timestamp": datetime.now().isoformat()
        }
    )
    print(f"Серия измерений №{i}")
    print(f"Sent temperature: {temp}, status: {response_t.status_code}")
    print(f"Sent humidity: {hum}, status: {response_h.status_code}")
    time.sleep(10)