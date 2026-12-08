# skylab

# setup

1. Build Docker app and worker

```sh
# Build api container
docker build --build-arg APP=api -t skylab-api:dev .

# Build worker container
docker build --build-arg APP=worker -t skylab-worker:dev .

# Build relay container
docker build --build-arg APP=relay -t skylab-relay:dev .
```

2. Create skylab namespace

```sh
kubectl create namespace skylab

# Optional set current namespace context to skylab so I don't need to set to -n skylab on subsequent kubectl commands
kubectl config set-context --current --namespace=skylab
```

3. Check services deployed on Docker compose are accessible within the network

```sh
# Run docker compose services first
docker compose up -d

# Set DATABASE_URL to the PostgreSQL URL reachable from your shell, then apply migrations
goose -dir migrations postgres "$DATABASE_URL" up

# Create the Kafka topic used by the relay and worker
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic ride.requested --partitions 3 --replication-factor 1

# Run netshoot container
kubectl run net-debug --image=nicolaka/netshoot --restart=Never --rm --it -- sh
```

In netshoot shell:

```sh
nc -vz -w 3 db.skylab.orb.local 5432
nc -vz -w 3 redis.skylab.orb.local 6379
nc -vz -w 3 kafka.skylab.orb.local 39092
```

4. Apply configmap and add secret entries for database and redis credentials

```sh
kubectl apply -f k8s/configmap.yaml

kubectl create secret generic skylab-secret \
  --from-literal='DATABASE_URL=<DATABASE_URL_MAPPED_TO_ORB_URL>' \
  --from-literal='REDIS_URL=<REDIS_URL_MAPPED_TO_ORB_URL>'


# For verification
kubectl get configmaps
kubectl get secrets
```

skylab-config and skylab-secret should appear

5. Apply api deployment manifest for api pod deployment
```sh
kubectl apply -f k8s/api-deployment.yaml

# For verification and check if service is healthy
kubectl get pods -w
kubectl logs -f deployment/skylab-api
```

6. Apply api service config for mapping skylab-api port 80 to pod container port 7373
```sh
kubectl apply -f k8s/api-service.yaml

# For verification
kubectl port-forward service/skylab-api 8080:80

# Open curl in another terminal, should be "ok"
curl http://localhost:8080/healthz
```

7. Apply relay and worker deployments
```sh
kubectl apply -f k8s/worker-deployment.yaml
kubectl apply -f k8s/relay-deployment.yaml

# For verification
kubectl get deployments
kubectl get replicasets
kubectl get pods -o wide
kubectl logs -f deployment/skylab-worker
kubectl logs -f deployment/skylab-relay
```

## testing
Scale worker pods to 3 replicas, get the last pod, and delete it
```sh
kubectl scale deployment skylab-worker --replicas=3
kubectl get pods
kubectl delete pod skylab-worker-<last-pod-id>
kubectl get pods -w
```

K8s should replace the removed pod. Kafka should also rebalance its consumer group as well

## troubleshoot

I'm using orbstack for the GUI management but I'll put it here to take notes:

List all pods
```sh
kubectl get pods
```

Describe the specific pod
```sh
kubectl describe pod <pod-name>
```

Get current logs of specific pod

```sh
kubectl logs <pod-name>

# for crashed container
kubectl logs <pod-name> --previous
```

Inspect cluster events

```sh
kubectl get events
```

Run a container inside the cluster
```sh
kubectl exec -it NAME -- <command>
```

When making changes to Dockerfile when it is already deployed, do:

```sh
kubectl rollout restart deployment/skylab-api -n skylab
kubectl rollout restart deployment/skylab-worker -n skylab
kubectl rollout restart deployment/skylab-relay -n skylab
```
