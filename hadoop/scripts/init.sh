#!/bin/bash
set -e

until hdfs dfsadmin -safemode wait; do
    sleep 3
done

until hdfs dfsadmin -report | grep -Fq 'Live datanodes (3):'; do
    sleep 3
done

if hdfs dfs -test -e /events/events.csv; then
    echo "File already exists"
    exit 0
fi

java -cp /app/hadoop-events-1.0.jar EventGenerator /tmp/events.csv

hdfs dfs -mkdir -p /events
hdfs dfs -put /tmp/events.csv /events/events.csv

rm /tmp/events.csv

echo "Upload completed"
