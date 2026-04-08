import requests
import random
from datetime import datetime
import time

for i in range (1,10):
    response=requests.post(
        "http://localhost:8080/api/measurements",
        json={
            "sensor_id":1,
            "value":round(random.normalvariate(23,3),1),
            "timestamp": datetime.now().isoformat()
        }
    )
    print(f"Sent: {response.status_code}")
    time.sleep(10)