# Convenience targets for the mock gateway, the eval scenarios and the
# service. The Python targets need Python 3.10+ and no pip packages.

PYTHON ?= python3
GATEWAY_URL ?= http://localhost:9000
SERVICE_URL ?= http://localhost:8080
TETON_DB_PORT ?= 5432
DATABASE_URL ?= postgres://teton:teton@localhost:$(TETON_DB_PORT)/teton?sslmode=disable
RUN_DIR ?= .run
SCENARIO ?= smoke
# GATEWAY_ENV is the mock gateway's failure profile; the knobs are in
# mock_gateway/README.md:
#   GATEWAY_ENV="FAIL_5XX_RATE=0.3 DROP_RATE=0.1" make up
GATEWAY_ENV ?=
# GRADE_ARGS goes to the harness, so a scenario can be run at another shape:
#   make grade SCENARIO=baseline GRADE_ARGS="--events 10000 --rps 100 --users 500"
GRADE_ARGS ?=

.PHONY: help gateway example smoke baseline burst adversarial reset health \
	build run up down devices grade test test-integration lint vuln check \
	compose-up compose-down

help:
	@echo "Targets:"
	@echo "  gateway        run the mock push gateway on :9000"
	@echo "  example        the challenge's stub, for the API contract only"
	@echo "  smoke          run the smoke scenario against \$$SERVICE_URL"
	@echo "  baseline       run the baseline scenario"
	@echo "  burst          run the burst scenario"
	@echo "  adversarial    run the adversarial scenario (restart gateway with high failure rates first)"
	@echo "  reset          clear the gateway's in-memory state"
	@echo "  health         check the gateway is up"
	@echo ""
	@echo "Service:"
	@echo "  build            compile the service into bin/teton"
	@echo "  run              build and run the service against \$$DATABASE_URL"
	@echo "  up               start the database, the gateway and the service in the background"
	@echo "  down             stop what 'up' started"
	@echo "  devices          register the devices the harness needs (see register_devices.py)"
	@echo "  grade            run the scenario through the harness in eval/ and print its scorecard"
	@echo "  test             unit tests, no database needed"
	@echo "  test-integration the unit tests plus the ones that need a real Postgres"
	@echo "  lint             golangci-lint, needs the tool installed"
	@echo "  check            everything that needs only Go and Docker"
	@echo "  compose-up       start Postgres"
	@echo "  compose-down     stop Postgres and delete its volume"
	@echo ""
	@echo "Override SERVICE_URL=... to point eval at your service."

gateway:
	$(PYTHON) -u mock_gateway/server.py

# example is the challenge's stub, kept so the API contract can be read
# end-to-end. It is not the solution: it delivers once per event and keeps
# nothing, and it would take the port the service needs.
example:
	@echo "the example stub is the challenge's, for the API contract only."
	@echo "the solution: make up, then make devices, then make baseline."

smoke baseline burst:
	$(MAKE) grade SCENARIO=$@

adversarial:
	@echo "the gateway is restarted with the failure knobs"
	@$(MAKE) up GATEWAY_ENV="FAIL_5XX_RATE=0.3 DROP_RATE=0.1"
	$(MAKE) grade SCENARIO=$@

# grade runs the scenario through the harness in eval/ and prints its
# scorecard. A delivery rate of zero means the harness registered no
# devices: the service delivers to the devices registered through
# POST /devices and never invents one.
grade:
	@mkdir -p $(RUN_DIR)
	@$(PYTHON) eval/run.py $(SCENARIO) $(GRADE_ARGS) --target $(SERVICE_URL) | tee $(RUN_DIR)/grade.txt
	@grep -qE "delivery_rate +0\.00%" $(RUN_DIR)/grade.txt && \
		echo "delivery_rate 0 % means the harness registered no devices: run 'make devices' and repeat" || true

reset:
	curl -s -X POST $(GATEWAY_URL)/_reset; echo

health:
	curl -s $(GATEWAY_URL)/_health; echo

build:
	go build -o bin/teton ./cmd/teton

# run builds first and runs the binary, not `go run`: a wrapper process that
# outlives its child leaves the port bound after a kill -9, and the restart
# then dies with "address already in use".
run: build
	DATABASE_URL=$(DATABASE_URL) ./bin/teton

# up starts everything in the background: the database, the gateway and the
# service. It is idempotent, and it leaves the service where the harness can
# find it.
up:
	@mkdir -p $(RUN_DIR)
	docker compose up -d --wait db
	@if [ -f $(RUN_DIR)/gateway.pid ] && kill -0 $$(cat $(RUN_DIR)/gateway.pid) 2>/dev/null; then \
		kill $$(cat $(RUN_DIR)/gateway.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/gateway.pid; \
	fi
	@if curl -s -m 2 $(GATEWAY_URL)/_health >/dev/null 2>&1; then \
		echo "a gateway is already up on $(GATEWAY_URL) and is not ours; stop it to change the profile"; \
		test -z "$(GATEWAY_ENV)" || exit 1; \
	else \
		$(GATEWAY_ENV) nohup $(PYTHON) -u mock_gateway/server.py > $(RUN_DIR)/gateway.log 2>&1 & \
		echo $$! > $(RUN_DIR)/gateway.pid; \
		echo "started the gateway on $(GATEWAY_URL) $(GATEWAY_ENV)"; \
	fi
	@$(MAKE) build
	@if [ -f $(RUN_DIR)/service.pid ] && kill -0 $$(cat $(RUN_DIR)/service.pid) 2>/dev/null; then \
		echo "the service is already up"; \
	else \
		DATABASE_URL=$(DATABASE_URL) nohup ./bin/teton > $(RUN_DIR)/service.log 2>&1 & \
		echo $$! > $(RUN_DIR)/service.pid; \
	fi
	@curl -s -m 2 -o /dev/null $(SERVICE_URL)/ || { \
		for i in $$(seq 1 60); do \
			curl -s -m 2 -o /dev/null $(SERVICE_URL)/ && exit 0; \
			sleep 1; \
		done; \
		echo "the service did not answer within 60s; see $(RUN_DIR)/service.log" >&2; \
		exit 1; \
	}
	@echo "the service is up at $(SERVICE_URL)"

down:
	-@if [ -f $(RUN_DIR)/service.pid ]; then \
		kill $$(cat $(RUN_DIR)/service.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/service.pid; \
	fi
	-@if [ -f $(RUN_DIR)/gateway.pid ]; then \
		kill $$(cat $(RUN_DIR)/gateway.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/gateway.pid; \
	fi
	docker compose down

# devices registers the devices the harness needs. The service delivers to
# the devices registered through POST /devices, so a harness that registers
# none has nothing to deliver to.
devices:
	$(PYTHON) register_devices.py --target $(SERVICE_URL)

test:
	go test -race -shuffle=on -count=1 ./...

# The tests open their own databases and pools. The service must not share
# the server while they run, or Postgres says "too many clients already".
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
