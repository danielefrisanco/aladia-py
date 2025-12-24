#!/bin/sh

echo "Waiting for Debezium to start..."
until curl -s -f http://debezium:8083/connectors > /dev/null; do
  echo "Debezium API not ready yet... sleeping"
  sleep 5
done

echo "Checking if connector is already registered..."
if curl -s http://debezium:8083/connectors | grep -q "inventory-connector"; then
  echo "Connector already exists."
else
  echo "Registering connector..."
  curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
    http://debezium:8083/connectors/ -d '{
    "name": "inventory-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "tasks.max": "1",
      "database.hostname": "source-db",
      "database.port": "5432",
      "database.user": "aladia_user",
      "database.password": "aladia_pass",
      "database.dbname": "source_db",
      "topic.prefix": "fullfillment",
      "table.include.list": "public.orders",
      "plugin.name": "pgoutput"
    }
  }'
fi