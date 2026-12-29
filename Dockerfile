FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /pubsub-to-pubsub .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /pubsub-to-pubsub /app/pubsub-to-pubsub
ENTRYPOINT ["/app/pubsub-to-pubsub"]
