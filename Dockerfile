FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/gondolier ./cmd/gondolier

FROM alpine:3.21
RUN apk add --no-cache ca-certificates curl jq bash helm kustomize
COPY --from=builder /out/gondolier /usr/local/bin/gondolier
ENV GONDOLIER_HOST=0.0.0.0
ENV GONDOLIER_DATA_DIR=/var/lib/gondolier
VOLUME ["/var/lib/gondolier"]
EXPOSE 7100-7110
ENTRYPOINT ["gondolier"]
CMD ["serve"]
