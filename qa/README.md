# Skylab QA

Run the unit and infrastructure-free HTTP tests from the repository root.

```sh
go test ./...
```

Start the isolated Docker Compose project and run the full Go suite. Some tests intentionally fail against the implementation under review.

```sh
docker compose --project-name skylab-qa --env-file /dev/null -f qa/compose.yaml up -d --wait --wait-timeout 60
SKYLAB_QA_INTEGRATION=1 go test -race -v -count=1 -timeout=100s ./...
```

The Go integration tests use a new PostgreSQL database per fixture, dedicated Redis logical databases, and unique Kafka consumer groups. Kafka-only integration tests also use unique topics. The HTTP smoke flow uses the application's fixed `ride.requested` topic on the QA broker. Run one Go integration suite at a time so its Redis fixture databases stay exclusive.

To reproduce one failure, replace `./...` with `./qa -run '^TestName$'`. The fixture only targets loopback ports 15483, 16483, and 19083.

Run the booking and outbox scenarios with `./qa -run 'Outbox|KafkaOutage|HTTPBookingToKafka'`. The outage tests block only the relay producer's connections to the QA Kafka broker, then restore access to the same broker.

## Kubernetes smoke test on OrbStack

Keep the QA Compose project running. Build the two QA images and run the smoke script.

```sh
docker build --build-arg APP=api -t skylab-api:qa .
docker build --build-arg APP=worker -t skylab-worker:qa .
bash qa/kubernetes-smoke.sh
```

The script uses the `orbstack` context by default and creates the `skylab-qa` namespace. It stops if that namespace exists. It applies the repository manifests with QA image tags and QA connection settings, then verifies an allocation before and after scaling to three workers and deleting a worker pod. The script explicitly applies the migrations and creates the required Kafka topic. It removes the namespace and its database on exit. Kubernetes smoke tests use Redis DB 0 on the QA Redis instance.

When finished, remove the isolated Compose resources and the volumes created by that project.

```sh
docker compose --project-name skylab-qa --env-file /dev/null -f qa/compose.yaml down --volumes
```
