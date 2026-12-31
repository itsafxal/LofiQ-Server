# Build stage
FROM golang:1.23-alpine AS builder
WORKDIR /app

COPY go.mod ./
COPY *.go ./
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /listen-together-server .

# Final minimal runtime stage
FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /listen-together-server /app/listen-together-server

ENV PORT=8080
EXPOSE 8080

ENTRYPOINT ["/app/listen-together-server"]
