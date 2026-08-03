#!/bin/bash

echo "========================================="
echo "KAFKA + SPARK SETUP"
echo "========================================="

TOPIC="football_events"

JAR_DIR="/home/jovyan/kafka-jars"

JAR_1="spark-sql-kafka-0-10_2.12-3.5.0.jar"
JAR_2="kafka-clients-3.4.1.jar"
JAR_3="spark-token-provider-kafka-0-10_2.12-3.5.0.jar"

URL_1="https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/$JAR_1"
URL_2="https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/$JAR_2"
URL_3="https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/$JAR_3"

echo ""
echo "========================================="
echo "CHECKING DOCKER CONTAINERS"
echo "========================================="

docker ps | grep broker > /dev/null

if [ $? -eq 0 ]; then
    echo "BROKER CONTAINER OK"
else
    echo "ERROR: broker container not running"
    exit 1
fi

docker ps | grep sparkstreaming > /dev/null

if [ $? -eq 0 ]; then
    echo "SPARK CONTAINER OK"
else
    echo "ERROR: sparkstreaming container not running"
    exit 1
fi

echo ""
echo "========================================="
echo "CHECKING KAFKA TOPIC"
echo "========================================="

TOPIC_EXISTS=$(docker exec broker \
/opt/kafka/bin/kafka-topics.sh \
--list \
--bootstrap-server localhost:9092 | grep "^${TOPIC}$")

if [ "$TOPIC_EXISTS" = "$TOPIC" ]; then

    echo "TOPIC ALREADY EXISTS -> $TOPIC"

else

    echo "CREATING TOPIC -> $TOPIC"

    docker exec broker \
    /opt/kafka/bin/kafka-topics.sh \
    --create \
    --topic $TOPIC \
    --bootstrap-server localhost:9092 \
    --partitions 1 \
    --replication-factor 1

fi

echo ""
echo "========================================="
echo "LISTING TOPICS"
echo "========================================="

docker exec broker \
/opt/kafka/bin/kafka-topics.sh \
--list \
--bootstrap-server localhost:9092

echo ""
echo "========================================="
echo "CHECKING JAR FOLDER"
echo "========================================="

docker exec sparkstreaming mkdir -p $JAR_DIR

echo "JAR DIRECTORY READY -> $JAR_DIR"

echo ""
echo "========================================="
echo "CHECKING SPARK KAFKA JARS"
echo "========================================="

docker exec sparkstreaming bash -c "

cd $JAR_DIR

if [ -f '$JAR_1' ]; then
    echo '$JAR_1 already exists'
else
    echo 'DOWNLOADING $JAR_1'
    wget -q --show-progress $URL_1
fi

if [ -f '$JAR_2' ]; then
    echo '$JAR_2 already exists'
else
    echo 'DOWNLOADING $JAR_2'
    wget -q --show-progress $URL_2
fi

if [ -f '$JAR_3' ]; then
    echo '$JAR_3 already exists'
else
    echo 'DOWNLOADING $JAR_3'
    wget -q --show-progress $URL_3
fi

"

echo ""
echo "========================================="
echo "FINAL JAR LIST"
echo "========================================="

docker exec sparkstreaming ls -lh $JAR_DIR

echo ""
echo "========================================="
echo "CHECKING KAFKA CONNECTION"
echo "========================================="

docker exec broker \
/opt/kafka/bin/kafka-topics.sh \
--describe \
--topic $TOPIC \
--bootstrap-server localhost:9092

echo ""
echo "========================================="
echo "SETUP FINISHED SUCCESSFULLY"
echo "========================================="