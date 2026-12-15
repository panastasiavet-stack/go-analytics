FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/analytics ./cmd/server

FROM scratch
COPY --from=build /out/analytics /analytics
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/analytics"]
