############################
# STEP 1 build base
############################
FROM golang:1.26-alpine3.21 AS build-base
ENV GOTOOLCHAIN=auto
WORKDIR /build
COPY ["go.mod", "go.sum", "./"]
RUN go mod download

############################
# STEP 2 builder
############################
FROM build-base AS builder
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /build/bin/service main.go

############################
# STEP 3 runtime image (includes chromium for synthetic browser probes)
############################
FROM alpine:3.21
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata chromium && \
    adduser -D -u 10001 opsway
COPY --from=builder /build/bin/service /usr/bin/service
USER 10001:10001
ENTRYPOINT [ "service" ]
