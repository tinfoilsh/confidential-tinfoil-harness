# syntax=docker/dockerfile:1

FROM golang:1.27.5-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d AS build
COPY go.mod go.sum *.go /src/tinfoil-harness/
COPY internal/ /src/tinfoil-harness/internal/
COPY cmd/ /src/tinfoil-harness/cmd/
WORKDIR /src/tinfoil-harness
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w -buildid=' -o /confidential-tinfoil-harness .
# The harness runs the image converter beside it. Its decoders are built
# without their assembly, so a bug in one stays within Go's bounds checks.
RUN CGO_ENABLED=0 go build -tags noasm -trimpath -ldflags='-s -w -buildid=' -o /image-convert ./cmd/image-convert

FROM gcr.io/distroless/static-debian12:nonroot@sha256:1b7b9f0f0e0a1d2155f531db587cc48ec26aaf97ab64364225f5bf18a054e66a
COPY --from=build /confidential-tinfoil-harness /confidential-tinfoil-harness
COPY --from=build /image-convert /image-convert
EXPOSE 8081 8082
ENTRYPOINT ["/confidential-tinfoil-harness"]
