FROM golang:alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/gondolier ./cmd/gondolier \
    && CGO_ENABLED=0 go build -o /out/gdl ./cmd/gdl

FROM alpine:3.23
RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates curl jq bash helm kustomize \
    && adduser -D -u 1000 gondolier \
    && mkdir -p /var/lib/gondolier \
    && chown 1000:1000 /var/lib/gondolier
COPY --from=builder /out/gondolier /usr/local/bin/gondolier
COPY --from=builder /out/gdl /usr/local/bin/gdl
USER 1000:1000
ENV GONDOLIER_HOST=0.0.0.0
ENV GONDOLIER_DATA_DIR=/var/lib/gondolier
VOLUME ["/var/lib/gondolier"]
EXPOSE 7100-7110
ENTRYPOINT ["gondolier"]
CMD ["serve"]
