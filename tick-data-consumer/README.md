# tick data consumer

Service for consuming qubic tick data messages from a message broker.

## Build

`go build` in the module root directory will create the executable.

## Run tests

`go test -p 1 -tags ci ./...` will run all unit tests.

## Prerequisites

The application needs kafka to be installed. The topics need to be created before starting the application.

## Configuration

### Configuration options

You can use command line properties or environment variables. Environment variables need to be prefixed with `QUBIC_TICK_DATA_CONSUMER_`.

The following properties (with defaults) can be set:

```properties
--elastic-addresses=[https://localhost:9200]
--elastic-username=qubic-ingestion
--elastic-password=
--elastic-index-name=qubic-tick-data-alias
--elastic-certificate=http_ca.crt
--elastic-max-retries=15
--broker-bootstrap-servers=localhost:9092
--broker-consume-topic=qubic-tick-data
--broker-consumer-group=qubic-elastic
--redis-enabled=false
--redis-master-name=elastic-redis
--redis-sentinel-addresses=[localhost:26379]
--redis-sentinel-password=
--redis-password=
--redis-db=0
--redis-key-name=tick-data:highest
--redis-timeout=2s
--sync-metrics-port=9999
--sync-metrics-namespace=qubic_kafka
```

`
--elastic-addresses=
`
Elasticsearch url(s).

`
--elastic-username=
`
Elasticsearch username that is allowed to index documents.

`
--elastic-password=
`
Password of the elasticsearch user.

`
--elastic-index-name
`
The name of the elasticsearch index to write to. Must be an alias.

`
--elastic-certificate=
`
Path to the ssl certificate of the elasticsearch server for the ssl connection.

`
--elastic-max-retries=
`
Number of maximum retries for indexing elasticsearch documents.

`
--broker-bootstrap-servers=
`
Kafka bootstrap server urls.

`
--broker-consume-topic=
`
Topic name consuming event kafka messages from.

`
--broker-consumer-group=
`
Group name used for consuming messages.

`
--redis-enabled=
`
Publishes the highest tick that was ingested into elasticsearch to redis (hash with the fields `tickNumber` and `epoch`).
The status service needs it to run without archiver. Use the redis that belongs to the elasticsearch cluster this
consumer writes to. Redis errors are logged and counted (`..._tick_store_error_count`) but do not stop the ingestion.

`
--redis-key-name=
`
Redis key of the highest tick. Needs to match the key that is configured in the status service.

`
--redis-timeout=
`
Maximum time a redis update can block the ingestion.

`
--sync-metrics-port=
`
Port for exposing prometheus metrics. Access default with `curl localhost:9999/metrics` for example.

`
--sync-metrics-namespace=
`
Namespace (prefix) for prometheus metrics.