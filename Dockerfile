FROM golang:1.27.5-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/gomqtt ./cmd

FROM alpine:3.22
RUN apk --no-cache add ca-certificates tzdata \
    && adduser -D -H -u 10001 gomqtt
WORKDIR /app
COPY --from=builder /out/gomqtt ./gomqtt
COPY config/default.json config/roles.json ./config/
USER gomqtt

EXPOSE 1883 8080 8081 9001

ENTRYPOINT ["/app/gomqtt"]
