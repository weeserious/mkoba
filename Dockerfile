# Build a static binary, then ship it alone on a distroless base: no shell,
# no package manager, runs as a non-root user.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mkoba ./cmd/mkoba

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/mkoba /mkoba
EXPOSE 8080
ENTRYPOINT ["/mkoba"]
CMD ["api"]
