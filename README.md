# go-analytics

High-load event ingestion service with streaming analytics (rolling average, z-score anomaly detection) on pure Go.

## Build

    go build -o bin/analytics ./cmd/server

## Run

    ADDR=:8080 ./bin/analytics
