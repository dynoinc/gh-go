FROM golang:1.27.5-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY client ./client
COPY cmd ./cmd
COPY internal ./internal
COPY proto ./proto
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /bin/frontend ./cmd/frontend

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /bin/frontend /bin/frontend
EXPOSE 5051
ENTRYPOINT ["/bin/frontend"]
