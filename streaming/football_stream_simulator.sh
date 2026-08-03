#!/bin/bash

TOPIC="football_events"
BROKER="localhost:9092"

send_event () {

JSON=$1

printf "%s\n" "$JSON" | docker exec -i broker \
/opt/kafka/bin/kafka-console-producer.sh \
--topic $TOPIC \
--bootstrap-server $BROKER > /dev/null

}

leagues=(
"Premier League"
"La Liga"
"Serie A"
"Bundesliga"
"Ligue 1"
"Champions League"
)

teams=(
"Manchester City"
"Arsenal"
"Liverpool"
"Barcelona"
"Real Madrid"
"Inter"
"Milan"
"Bayern"
"Dortmund"
"PSG"
)

players=(
"Haaland"
"Saka"
"Salah"
"Lewandowski"
"Bellingham"
"Lautaro"
"Leao"
"Musiala"
"Brandt"
"Mbappe"
)

EVENT_TYPES=(
"Goal"
"Goal"
"Goal"
"Goal"
"Yellow Card"
"Red Card"
"Substitution"
"VAR"
)

fixture_id=2000

clear

echo "==============================================="
echo " LIVE FOOTBALL STREAMING SIMULATOR"
echo "==============================================="
echo ""

echo "Kafka Topic: $TOPIC"
echo "Broker: $BROKER"
echo ""

echo "Streaming started..."
echo ""

while true

do

league=${leagues[$RANDOM % ${#leagues[@]}]}
team=${teams[$RANDOM % ${#teams[@]}]}
player=${players[$RANDOM % ${#players[@]}]}
event_type=${EVENT_TYPES[$RANDOM % ${#EVENT_TYPES[@]}]}

minute=$((RANDOM % 90 + 1))

current_time=$(date '+%Y-%m-%d %H:%M:%S')

json=$(cat <<EOF
{"fixture_id":$fixture_id,"league":"$league","team":"$team","player":"$player","event_type":"$event_type","minute":$minute,"event_time":"$current_time"}
EOF
)

send_event "$json"

echo "[$current_time] EVENT SENT"
echo "$json"
echo "------------------------------------------------"
echo ""

fixture_id=$((fixture_id + 1))

sleep $((RANDOM % 5 + 2))

done