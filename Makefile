# Convenience targets for the mock gateway, the eval scenarios and the
# service. The Python targets need Python 3.10+ and no pip packages.

PYTHON ?= python3
GATEWAY_URL ?= http://localhost:9000
SERVICE_URL ?= http://localhost:8080
TETON_DB_PORT ?= 5432
DATABASE_URL ?= postgres://teton:teton@localhost:$(TETON_DB_PORT)/teton?sslmode=disable

.PHONY: help gateway example smoke baseline burst adversarial reset health \
	build run test test-integration lint check compose-up compose-down

help:
	@echo "Targets:"
	@echo "  gateway        run the mock push gateway on :9000"
	@echo "  example        run the example stub service on :8080 (replace with yours)"
	@echo "  smoke          run the smoke scenario against \$$SERVICE_URL"
	@echo "  baseline       run the baseline scenario"
	@echo "  burst          run the burst scenario"
	@echo "  adversarial    run the adversarial scenario (restart gateway with high failure rates first)"
	@echo "  reset          clear the gateway's in-memory state"
	@echo "  health         check the gateway is up"
	@echo ""
	@echo "Service:"
	@echo "  build            compile the service into bin/teton"
	@echo "  run              run the service against \$$DATABASE_URL"
	@echo "  test             unit tests, no database needed"
	@echo "  test-integration the unit tests plus the ones that need a real Postgres"
	@echo "  lint             golangci-lint, needs the tool installed"
	@echo "  check            everything that needs only Go and Docker"
	@echo "  compose-up       start Postgres"
	@echo "  compose-down     stop Postgres and delete its volume"
	@echo ""
	@echo "Override SERVICE_URL=... to point eval at your service."

gateway:
	$(PYTHON) mock_gateway/server.py

example:
	$(PYTHON) example_solution/service.py

smoke:
	$(PYTHON) eval/run.py smoke --target $(SERVICE_URL)

baseline:
	$(PYTHON) eval/run.py baseline --target $(SERVICE_URL)

burst:
	$(PYTHON) eval/run.py burst --target $(SERVICE_URL)

adversarial:
	@echo "Make sure the gateway is restarted with:"
	@echo "  FAIL_5XX_RATE=0.3 DROP_RATE=0.1 make gateway"
	$(PYTHON) eval/run.py adversarial --target $(SERVICE_URL)

reset:
	curl -s -X POST $(GATEWAY_URL)/_reset; echo

health:
	curl -s $(GATEWAY_URL)/_health; echo

build:
	go build -o bin/teton ./cmd/teton

run:
	DATABASE_URL=$(DATABASE_URL) go run ./cmd/teton

test:
	go test -race -shuffle=on -count=1 ./...

test-integration:
	docker compose up -d --wait db
	DATABASE_URL=$(DATABASE_URL) go test -race -shuffle=on -count=1 -tags=integration ./...

lint:
	golangci-lint run ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...

check:
	@test -z "$$(gofmt -l internal cmd)" || (gofmt -l internal cmd && exit 1)
	go vet ./... && go vet -tags=integration ./...
	$(MAKE) test
	$(MAKE) test-integration

compose-up:
	docker compose up -d --wait db

compose-down:
	docker compose down -v
