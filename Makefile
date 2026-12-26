IMAGE ?= llmux-gateway
TAG   ?= dev
# O Postgres do docker-compose, para make run; sobrescreva pelo ambiente.
LLMUX_DATABASE_URL ?= postgres://llmux:llmux@localhost:5432/llmux?sslmode=disable
LLMUX_REDIS_URL ?= redis://localhost:6379/0
LLMUX_RABBITMQ_URL ?= amqp://llmux:llmux@localhost:5672/

.PHONY: all build test lint run run-worker docker-build up down k8s-up k8s-down clean

# all é o primeiro alvo para que `make` sem argumento rode o mesmo que o CI.
all: lint test build

build:
	go build -o bin/ ./cmd/gateway ./cmd/worker

test:
	go test -race -coverprofile=coverage.out ./...

lint:
	golangci-lint run

run:
	LLMUX_DATABASE_URL='$(LLMUX_DATABASE_URL)' LLMUX_REDIS_URL='$(LLMUX_REDIS_URL)' LLMUX_RABBITMQ_URL='$(LLMUX_RABBITMQ_URL)' go run ./cmd/gateway

run-worker:
	LLMUX_DATABASE_URL='$(LLMUX_DATABASE_URL)' LLMUX_RABBITMQ_URL='$(LLMUX_RABBITMQ_URL)' go run ./cmd/worker

docker-build:
	docker build -t $(IMAGE):$(TAG) .

# --build porque o gateway é código deste repositório: sem ele, o compose usaria
# a imagem da última vez e ignoraria as mudanças.
up:
	docker compose -f deploy/docker-compose.yml up --build -d

down:
	docker compose -f deploy/docker-compose.yml down

# O contexto vai explícito em todo comando: sem ele, o kubectl usaria o contexto ativo,
# que pode ser outro cluster.
KUBECTL = kubectl --context kind-llmux

# O manifesto oficial do KEDA, conferido: ele instala permissões amplas no cluster, e um
# arquivo trocado na release seria aplicado sem ninguém ver.
KEDA_VERSION = 2.21.1
KEDA_SHA256 = a84d4e6a53df3ad88f6a69e3288b6cbbd699746f9deaea8c7237cbc345061d58
KEDA_FILE = bin/keda-$(KEDA_VERSION).yaml

$(KEDA_FILE):
	mkdir -p bin
	curl -fsSLo $@.tmp https://github.com/kedacore/keda/releases/download/v$(KEDA_VERSION)/keda-$(KEDA_VERSION).yaml
	echo "$(KEDA_SHA256)  $@.tmp" | sha256sum -c --quiet
	mv $@.tmp $@

k8s-up: $(KEDA_FILE)
	kind get clusters | grep -qx llmux || kind create cluster --config deploy/k8s/kind-cluster.yaml
	docker build -t llmux-fakeollama:dev --target fakeollama .
# Sem o atestado de proveniência, que leva a data do build: com ele, o id da imagem, que é
# a tag, mudaria a cada build.
	docker build --provenance=false -t $(IMAGE):dev .
	kind load docker-image --name llmux llmux-fakeollama:dev
# As dependências antes: sem o banco, o gateway sai com erro, e os reinícios da subida
# esconderiam um reinício de verdade.
	$(KUBECTL) apply -k deploy/k8s/overlays/kind/deps
	$(KUBECTL) -n llmux wait --for=condition=Available deployment/redis deployment/fakeollama --timeout=300s
	$(KUBECTL) -n llmux rollout status statefulset/postgres --timeout=300s
	$(KUBECTL) -n llmux rollout status statefulset/rabbitmq --timeout=300s
# server-side: os CRDs do KEDA passam do limite da anotação que o apply comum grava.
	$(KUBECTL) apply --server-side -f $(KEDA_FILE)
	$(KUBECTL) -n keda wait --for=condition=Available deployment --all --timeout=300s
# A tag é o id da imagem: com uma tag fixa, uma imagem nova não mudaria o manifesto, e os
# pods continuariam com o código antigo.
	TAG=$$(docker image inspect -f '{{slice .Id 7 19}}' $(IMAGE):dev) && \
	docker tag $(IMAGE):dev $(IMAGE):$$TAG && \
	kind load docker-image --name llmux $(IMAGE):$$TAG && \
	$(KUBECTL) kustomize deploy/k8s/overlays/kind | sed "s#image: $(IMAGE):dev#image: $(IMAGE):$$TAG#" | $(KUBECTL) apply -f -
	for d in prometheus gateway worker-usage worker-batch; do \
		$(KUBECTL) -n llmux rollout status deployment/$$d --timeout=420s || exit 1; done

k8s-down:
	kind delete cluster --name llmux

clean:
	rm -rf bin/ coverage.out
