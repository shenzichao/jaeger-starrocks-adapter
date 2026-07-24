FROM golang:1.26-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/jaeger-starrocks-adapter ./cmd/adapter

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/jaeger-starrocks-adapter /usr/local/bin/jaeger-starrocks-adapter
EXPOSE 17271 14270
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/jaeger-starrocks-adapter"]
