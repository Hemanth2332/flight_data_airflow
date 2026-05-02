import requests
import json


def fetch_flights():
    url = "https://opensky-network.org/api/states/all"
    response = requests.get(url)

    if response.status_code == 200:
        with open(f"/tmp/flight_data.json", "w") as f:
            f.write(json.dumps(response.json()["states"]))
        
        return f"/tmp/flight_data.json"
        
    else:
        raise Exception(f"API failed: {response.status_code}")
    

    