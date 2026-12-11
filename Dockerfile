# syntax=docker/dockerfile:1

# ---- build stage: stdlib-only, static binary -----------------------------
FROM golang:1.22-alpine AS build
WORKDIR /src
# No third-party modules are used; copying the manifest first keeps the
# build cache effective when only sources change.
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/tsstore ./cmd/tsstore

# ---- runtime stage --------------------------------------------------------
# Alpine's BusyBox provides wget for the HEALTHCHECK; the Go binary is
# statically linked (CGO_ENABLED=0), so no extra packages are required and
# the image builds without reaching package repositories.
FROM alpine:3.20
RUN adduser -D -u 10001 tsstore \
    && mkdir -p /data \
    && chown -R tsstore:tsstore /data
WORKDIR /app
COPY --from=build /out/tsstore /app/tsstore
RUN chmod +x /app/tsstore
USER tsstore
ENV TSSTORE_DATA_DIR=/data \
    TSSTORE_HOST=0.0.0.0 \
    TSSTORE_PORTS=8080 \
    GOMEMLIMIT=48MiB \
    TZ=UTC
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=20 \
    CMD wget -q -O /dev/null http://127.0.0.1:8080/health || exit 1
ENTRYPOINT ["/app/tsstore"]
