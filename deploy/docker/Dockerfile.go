FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go/go.mod go/go.sum ./go/
RUN cd go && go mod download
COPY go ./go
RUN cd go && CGO_ENABLED=0 go build -o /out/dp ./cmd/dp

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/dp /usr/local/bin/dp
COPY definitions ./definitions
COPY schemas ./schemas
ENTRYPOINT ["/usr/local/bin/dp"]
