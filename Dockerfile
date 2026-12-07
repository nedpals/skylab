# Build the Go application first
FROM golang:1.26 AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG APP=api

RUN CGO_ENABLED=0 go build -trimpath -o /bin/skylab ./cmd/${APP}

# Copy the compiled output to a scratch alpine image for runtime
FROM alpine:3

RUN apk add --no-cache ca-certificates

COPY --from=builder /bin/skylab /usr/local/bin/skylab

USER 65532:65532

ENTRYPOINT ["/usr/local/bin/skylab"]
