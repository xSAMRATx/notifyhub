# Multi-stage: build with the Go toolchain, run on scratch (tiny, no shell).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /notifyhub ./cmd/notifyhub

FROM scratch
COPY --from=build /notifyhub /notifyhub
# File-backed store lives here when DATABASE_URL is not set.
VOLUME ["/data"]
ENV DATA_FILE=/data/notifyhub.json PORT=8080
EXPOSE 8080
USER 65534:65534
ENTRYPOINT ["/notifyhub"]
