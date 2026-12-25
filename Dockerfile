# Multi-stage: build with the Go toolchain, run on scratch (tiny, no shell).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN mkdir -p /src/data-dir
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /notifyhub ./cmd/notifyhub

FROM scratch
COPY --from=build /notifyhub /notifyhub
# Scratch has no CA bundle: without this, HTTPS webhooks and SMTP STARTTLS
# certificate verification would always fail in the image.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
# File-backed store lives here when DATABASE_URL is not set. The directory
# must be owned by the runtime user or the store cannot write its snapshot
# (a fresh named volume inherits this ownership).
COPY --from=build --chown=65534:65534 /src/data-dir /data
VOLUME ["/data"]
ENV DATA_FILE=/data/notifyhub.json PORT=8080
EXPOSE 8080
USER 65534:65534
ENTRYPOINT ["/notifyhub"]
