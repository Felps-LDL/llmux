FROM golang:1.27.3 AS build
WORKDIR /src

# go.mod copiado antes do código para a camada de download ser reaproveitada
# enquanto as dependências não mudarem. go.sum* não falha enquanto não existir.
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
# CGO_ENABLED=0 porque a imagem final não tem libc; -trimpath tira caminhos
# locais do binário e -s -w remove tabela de símbolos e DWARF.
# Os dois binários na mesma imagem: um build e uma versão, com dois processos. O
# worker só troca o comando (/worker), e na Fase 5 os dois deployments usam esta
# imagem; duas imagens seriam dois builds que podem sair com versões diferentes.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/gateway ./cmd/worker

# O provedor falso do cluster local, numa imagem própria: código de teste não entra na de
# produção. Só é construído com --target fakeollama.
FROM build AS build-fakeollama
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/fakeollama ./cmd/fakeollama

FROM gcr.io/distroless/static-debian12:nonroot AS fakeollama
COPY --from=build-fakeollama /out/fakeollama /
USER nonroot:nonroot
ENTRYPOINT ["/fakeollama"]

# static em vez de scratch: traz certificados raiz (HTTPS aos provedores),
# tzdata e o usuário nonroot. Trade-offs no ADR 0001.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway /out/worker /
USER nonroot:nonroot
ENTRYPOINT ["/gateway"]
