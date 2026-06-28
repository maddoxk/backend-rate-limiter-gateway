# Build stage
FROM golang:1.22-alpine AS build
WORKDIR /src
ENV GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 go build -o /out/upstream ./cmd/upstream

# Gateway runtime
FROM alpine:3.20 AS gateway
RUN adduser -D -u 10001 app
WORKDIR /app
COPY --from=build /out/gateway /app/gateway
COPY config.yaml /app/config.yaml
USER app
EXPOSE 8080
ENTRYPOINT ["/app/gateway", "-config", "/app/config.yaml"]

# Demo upstream runtime
FROM alpine:3.20 AS upstream
RUN adduser -D -u 10001 app
WORKDIR /app
COPY --from=build /out/upstream /app/upstream
USER app
EXPOSE 9000
ENTRYPOINT ["/app/upstream", "-addr", ":9000"]
