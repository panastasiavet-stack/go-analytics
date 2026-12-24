# Go-сервис с аналитикой

Высоконагруженный сервис приёма событий с потоковой аналитикой на чистом Go: скользящее среднее (окно 50), обнаружение аномалий по z-оценке (порог 2 сигмы), пул воркеров, кэш Redis, метрики Prometheus, автомасштабирование HPA в Kubernetes.

## Эндпоинты

| Метод | Путь | Описание |
|--------|------|-------------|
| POST | /ingest | Принять JSON события `{"timestamp":..., "cpu":..., "rps":...}` |
| GET | /analyze | Снимок скользящего окна |
| GET | /healthz | Проба живучести (liveness) и готовности (readiness) |
| GET | /metrics | Экспозиция метрик Prometheus |
| GET | /debug/pprof/ | Профилирование CPU и кучи (heap) |

## Конфигурация

| Переменная | По умолчанию | Описание |
|-----|---------|-------------|
| ADDR | :8080 | Listen address |
| REDIS_ADDR | (empty) | Адрес Redis; кэш отключён, если пусто |
| WINDOW_SIZE | 50 | Размер скользящего окна |
| THRESHOLD | 2.0 | Порог z-оценки |
| WORKERS | 4 | Размер пула воркеров анализатора |
| QUEUE_SIZE | 4096 | Буфер канала приёма |

## Локальный запуск

    go build -o bin/analytics ./cmd/server
    REDIS_ADDR=127.0.0.1:6379 ADDR=:8080 ./bin/analytics

## Detector quality

    ./scripts/evaluate.sh 10000

Генерирует детерминированный поток (seed 42, 5% размеченных аномалий) и выводит TP/FP/FN/TN, точность (precision), полноту (recall), F1, accuracy и уровень ложных срабатываний (FP-rate) для порогов 2 сигмы и 3 сигмы.

## Развёртывание в Minikube

    docker build -t go-analytics:1.0.0 .
    minikube start --cpus=4 --memory=6g --driver=docker
    minikube image load go-analytics:1.0.0
    minikube addons enable ingress
    kubectl apply -f deploy/

## Мониторинг

    helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
    helm install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
      --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
      --set prometheus.prometheusSpec.ruleSelectorNilUsesHelmValues=false

ServiceMonitor и правило HighAnomalyRate поставляются в deploy/monitoring.yaml.

## Нагрузочное тестирование

    kubectl port-forward svc/analytics 8080:80 &
    hey -z 60s -c 200 -m POST -T application/json -D event.json http://127.0.0.1:8080/ingest
