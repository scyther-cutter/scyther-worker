FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
    && mkdir -p /out/work

FROM mwader/static-ffmpeg:7.1.1 AS ffmpeg

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=ffmpeg /ffmpeg /ffprobe /usr/local/bin/
COPY --from=build /out/worker /usr/local/bin/worker
# No shell for mkdir: /work comes ready, owned by nonroot, and the volume inherits that owner.
COPY --from=build --chown=65532:65532 /out/work /work
ENV WORK_DIR=/work
VOLUME /work
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/worker"]
