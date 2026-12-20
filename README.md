# go-analytics

High-load event ingestion service with streaming analytics on pure Go: rolling average (window 50), z-score anomaly detection (threshold 2 sigma), worker pool, Redis cache, Prometheus metrics, HPA autoscaling in Kubernetes.

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | /ingest | Accept event JSON `{"timestamp":..., "cpu":..., "rps":...}` |
| GET | /analyze | Rolling window snapshot |
| GET | /healthz | Liveness and readiness probe |
| GET | /metrics | Prometheus exposition |
| GET | /debug/pprof/ | CPU and heap profiling |

## Configuration

| Env | Default | Description |
|-----|---------|-------------|
| ADDR | :8080 | Listen address |
| REDIS_ADDR | (empty) | Redis endpoint, cache disabled if empty |
| WINDOW_SIZE | 50 | Rolling window size |
| THRESHOLD | 2.0 | Z-score threshold |
| WORKERS | 4 | Analyzer worker pool size |
| QUEUE_SIZE | 4096 | Ingest channel buffer |

## Run locally

    go build -o bin/analytics ./cmd/server
    REDIS_ADDR=127.0.0.1:6379 ADDR=:8080 ./bin/analytics

## Detector quality

    ./scripts/evaluate.sh 10000

Generates a deterministic stream (seed 42, 5% labeled anomalies) and reports TP/FP/FN/TN, precision, recall, F1, accuracy and FP-rate for the 2 sigma and 3 sigma thresholds.

## Deploy to Minikube

    docker build -t go-analytics:1.0.0 .
    minikube start --cpus=4 --memory=6g --driver=docker
    minikube image load go-analytics:1.0.0
    minikube addons enable ingress
    kubectl apply -f deploy/

## Monitoring

    helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
    helm install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
      --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
      --set prometheus.prometheusSpec.ruleSelectorNilUsesHelmValues=false

The ServiceMonitor and the HighAnomalyRate rule ship in deploy/monitoring.yaml.

## Load test

    kubectl port-forward svc/analytics 8080:80 &
    hey -z 60s -c 200 -m POST -T application/json -D event.json http://127.0.0.1:8080/ingest
