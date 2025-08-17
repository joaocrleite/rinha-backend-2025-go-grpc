FROM golang:1.24-alpine AS builder

WORKDIR /app

COPY go.mod ./
COPY go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/bifrost-watch ./bifrost
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/heimdall-battle ./heimdall

FROM gcr.io/distroless/static:nonroot

WORKDIR /app

COPY --from=builder /out/bifrost-watch ./
COPY --from=builder /out/heimdall-battle ./

USER nonroot:nonroot

EXPOSE 8080
EXPOSE 50051