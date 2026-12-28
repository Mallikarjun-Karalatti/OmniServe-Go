# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src

# go.mod is pure stdlib (no external dependencies / go.sum).
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN mkdir -p /out \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/omniserve ./cmd/omniserve \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/membership ./cmd/membership \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockworker ./cmd/mockworker

# Pin to a maintained Alpine minor release (includes BusyBox wget for healthchecks).
FROM alpine:3.24 AS runtime-base

RUN apk add --no-cache ca-certificates \
    && addgroup -S -g 10001 app \
    && adduser -S -D -H -u 10001 -G app -s /sbin/nologin app

WORKDIR /app
USER app

FROM runtime-base AS membership
COPY --from=builder --chown=app:app /out/membership /app/membership
EXPOSE 8090
ENTRYPOINT ["/app/membership"]

FROM runtime-base AS mockworker
COPY --from=builder --chown=app:app /out/mockworker /app/mockworker
EXPOSE 9001
ENTRYPOINT ["/app/mockworker"]

FROM runtime-base AS omniserve
COPY --from=builder --chown=app:app /out/omniserve /app/omniserve
EXPOSE 8081
ENTRYPOINT ["/app/omniserve"]
