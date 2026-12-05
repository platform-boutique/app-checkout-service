# Container image

Multi-stage [`Dockerfile`](https://github.com/platform-boutique/app-checkout-service/tree/main/Dockerfile):

| Stage | Base | What happens |
|---|---|---|
| builder | `golang:1.26-alpine` | `go mod download`, then `CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -ldflags="-s -w -X …/internal/obs.Version=… -X …/internal/obs.Commit=…" ./cmd/server` (BuildKit sets the target) |
| runtime | `alpine:3.24` (pinned by digest) + `apk upgrade --no-cache` | single binary at `/app/checkout-service`. The upgrade is there because the newest 3.24 image still ships busybox and openssl with HIGH findings; remove it once a fixed image is published |

- **Entrypoint:** `/app/checkout-service`. `GOTRACEBACK=single`.
- **User:** numeric `USER 10001:10001` (no `/etc/passwd` entry needed; the process writes nothing to disk, so a read-only root filesystem works).
- **Architecture:** the platform builds `linux/amd64` (owner decision 2026-11-14); the arm64 build was not run.
- **EXPOSE:** `5050`, `9090`. **`HEALTHCHECK`:** exec form `["/app/checkout-service", "healthcheck"]` (gRPC `grpc.health.v1` Check on `127.0.0.1:${PORT:-5050}`, 3 s deadline, no shell tools).
- **Image size:** 15.8 MB (`docker image inspect`, amd64, 2026-12-05). Alpine includes a shell, so `kubectl exec` works.
- `.dockerignore` excludes `vendor/` only; `.git` and `tests/` are sent in the build context.
