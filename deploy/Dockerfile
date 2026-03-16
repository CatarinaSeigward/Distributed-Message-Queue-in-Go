FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /gomqd ./cmd/gomqd

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /gomqd /usr/local/bin/gomqd
EXPOSE 4150 4151 4160 9100
ENTRYPOINT ["gomqd"]
