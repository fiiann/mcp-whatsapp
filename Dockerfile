# syntax=docker/dockerfile:1

# CGO-free build: modernc.org/sqlite is pure Go, so the runtime image can be
# minimal and the binary is portable.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mcp-whatsapp .

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata \
 && addgroup -g 1000 app \
 && adduser -D -u 1000 -G app app
COPY --from=build /out/mcp-whatsapp /usr/local/bin/mcp-whatsapp
USER 1000:1000
ENV MCP_WHATSAPP_STORE_DIR=/data
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/mcp-whatsapp"]
