FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ \
    ./cmd/gateway ./cmd/control ./cmd/worker ./cmd/mockllm

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
RUN addgroup -S -g 10001 fluxgate && adduser -S -D -H -u 10001 -G fluxgate fluxgate
COPY --from=build /out/ /usr/local/bin/
WORKDIR /app
COPY configs/gateway.example.yaml configs/gateway.example.yaml
USER 10001:10001
CMD ["gateway"]
