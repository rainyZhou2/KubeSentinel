FROM golang:1.25@sha256:699337d620559a59b4a2bb298ad59611e535d2ee755a34cf2d2a98f37578dc80 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
COPY plugins ./plugins
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /bin/ ./cmd/operator ./cmd/reliabilityctl ./cmd/scale-worker ./cmd/query-server

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /bin/operator /operator
COPY --from=build /bin/reliabilityctl /reliabilityctl
COPY --from=build /bin/scale-worker /scale-worker
COPY --from=build /bin/query-server /query-server
USER 65532:65532
ENTRYPOINT ["/operator"]
