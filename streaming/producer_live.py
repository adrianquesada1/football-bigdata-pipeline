import requests
import json
import time
from datetime import datetime

from kafka import KafkaProducer

# =========================================================
# API CONFIG
# =========================================================

import os
API_KEY = os.environ.get("API_FOOTBALL_KEY")
if not API_KEY:
    raise ValueError("Debes definir la variable de entorno API_FOOTBALL_KEY")

BASE_URL = "https://v3.football.api-sports.io"

# =========================================================
# LEAGUE MODE
# =========================================================

# SOLO LALIGA
LEAGUE_ID = 140

# TODAS LAS LIGAS
# LEAGUE_ID = None

# =========================================================
# KAFKA
# =========================================================

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "football_events"

# =========================================================
# HEADERS
# =========================================================

headers = {
    "x-rapidapi-host": "v3.football.api-sports.io",
    "x-rapidapi-key": API_KEY
}

# =========================================================
# API CALL
# =========================================================

def make_api_call(endpoint, params=None):

    response = requests.get(
        f"{BASE_URL}/{endpoint}",
        headers=headers,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    data = response.json()

    return data

# =========================================================
# GET LIVE MATCHES
# =========================================================

def get_live_matches():

    params = {
        "live": "all"
    }

    # si hay liga definida -> filtra
    if LEAGUE_ID is not None:
        params["league"] = LEAGUE_ID

    data = make_api_call(
        "fixtures",
        params
    )

    return data.get("response", [])

# =========================================================
# GET EVENTS
# =========================================================

def get_fixture_events(fixture_id):

    data = make_api_call(
        "fixtures/events",
        {
            "fixture": fixture_id
        }
    )

    return data.get("response", [])

# =========================================================
# MAIN LOOP
# =========================================================

sent_events = set()

if LEAGUE_ID:
    print("STREAMING LALIGA EVENTS...\n")
else:
    print("STREAMING ALL LIVE FOOTBALL EVENTS...\n")

while True:

    try:

        matches = get_live_matches()

        print(f"LIVE MATCHES: {len(matches)}\n")

        for match in matches:

            fixture_id = match["fixture"]["id"]

            home_team = match["teams"]["home"]["name"]
            away_team = match["teams"]["away"]["name"]

            league_name = match["league"]["name"]

            print(f"[{league_name}] {home_team} vs {away_team}")

            events = get_fixture_events(fixture_id)

            for event in events:

                event_id = (
                    fixture_id,
                    event["time"]["elapsed"],
                    event["type"],
                    event["team"]["name"]
                )

                if event_id in sent_events:
                    continue

                sent_events.add(event_id)

                if event["type"] == "Goal":

                    message = {

                        "fixture_id": fixture_id,

                        "league": league_name,

                        "team": event["team"]["name"],

                        "player": event["player"]["name"],

                        "event_type": event["type"],

                        "minute": event["time"]["elapsed"],

                        "event_time": datetime.now().strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )

                    }

                    producer.send(
                        TOPIC,
                        value=message
                    )

                    producer.flush()

                    print("\nGOAL SENT:")
                    print(message)
                    print()

        print("Waiting 30 seconds...\n")

        time.sleep(30)

    except Exception as e:

        print(f"ERROR: {e}")

        time.sleep(30) 
