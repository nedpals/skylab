# skylab

# setup

1. Build Docker app and worker

```sh
# Build api container
docker build --build-arg APP=api -t skylab-api:dev .

# Build worker container
docker build --build-arg APP=worker -t skylab-worker:dev .
```

2. Create skylab namespace

```sh
kubectl create namespace skylab

# Optional set current namespace context to skylab so I don't need to set to -n skylab on subsequent kubectl commands
kubectl config set-context --current --name=skylab
```

3. Check services deployed on Docker compose are accessible within the network

```sh
# Run docker compose services first
docker compose up -d

# Run netshoot container
kubectl run net-debug --image=nicolaka/netshoot --restart=Never --rm --it -- sh
```

In netshoot shell:

```sh
nc -vz -w 3 db.skylab.orb.local 5432
nc -vz -w 3 redis.skylab.orb.local 6379
nc -vz -w 3 kafka-broker.orb.local 39092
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

7. Apply worker deployment
```sh
kubectl apply -f k8s/worker-deployment.yaml

# For verification
kubectl get deployments
kubectl get replicasets
kubectl get pods -o wide
kubectl logs -f deployment/skylab-worker
```

# troubleshoot

When making changes to Dockerfile when it is already deployed, do:

```sh
kubectl rollout restart deployment/skylab-api -n skylab
kubectl rollout restart deployment/skylab-worker -n skylab
```
