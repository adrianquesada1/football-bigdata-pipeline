#!/bin/bash

echo "======================================"
echo " KAFKA LIVE CONSUMER - football_events"
echo "======================================"
echo ""

docker exec -it broker \
/opt/kafka/bin/kafka-console-consumer.sh \
--topic football_events \
--bootstrap-server localhost:9092