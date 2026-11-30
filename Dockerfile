# One image per service: docker build --build-arg SERVICE=api|worker .
FROM golang:1.27-alpine AS build
ARG SERVICE=api
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

# The worker needs ffmpeg; the API image stays minimal.
FROM alpine:3.22 AS worker
RUN apk add --no-cache ffmpeg && adduser -D -u 10001 app
COPY --from=build /out/app /app
USER app
ENTRYPOINT ["/app"]

FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
