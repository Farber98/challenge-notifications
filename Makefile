# Convenience targets. Requires Python 3.10+, no pip dependencies.

PYTHON ?= python3
GATEWAY_URL ?= http://localhost:9000
SERVICE_URL ?= http://localhost:8080

.PHONY: help gateway example smoke baseline burst adversarial reset health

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
	@echo
	@echo "Override SERVICE_URL=... to point eval at your service."
	@echo ""
	@echo "This fork:"
	@echo "  ready            a clean stack: the database wiped, the gateway and the service up, the devices registered"
	@echo "  scenario         one profile end to end: ready, run, grade, record, tear down"
	@echo "  crash            the same, with the service killed and restarted in the middle"
	@echo "  service          the service alone, to bring it back after a kill"
	@echo "  up               start the stack without wiping anything"
	@echo "  down             stop the stack; the database's rows stay"
	@echo "  clean            stop the stack and wipe the database"
	@echo "  devices          register the devices the harness needs"
	@echo "  drain            wait for the delivery queue to be empty"
	@echo "  grade            run a scenario through the harness in eval/ and print its scorecard"
	@echo "  build            compile the service into bin/teton"
	@echo "  run              build and run the service against \$$DATABASE_URL"
	@echo "  test             unit tests, no database needed"
	@echo "  test-integration the unit tests plus the ones that need a real Postgres"
	@echo "  lint             golangci-lint, needs the tool installed"
	@echo "  vuln             govulncheck"
	@echo "  check            everything that needs only Go and Docker"
	@echo "  compose-up       start Postgres"
	@echo "  compose-down     stop Postgres and delete its volume"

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

# The targets above are the challenge's own and are unchanged.
# The targets below are this fork's. 

# The recipes below call make recursively; without this each call prints its
# Entering/Leaving directory lines.
MAKEFLAGS += --no-print-directory

# Commands whose output matters print it themselves; make's echo of each
# recipe line is noise.
MAKEFLAGS += --silent

.PHONY: check-deps ready scenario crash service kill-service up down clean \
	devices drain grade record build run test test-integration lint vuln \
	check compose-up compose-down

TETON_DB_PORT ?= 5432
DATABASE_URL ?= postgres://teton:teton@localhost:$(TETON_DB_PORT)/teton?sslmode=disable
RUN_DIR ?= .run
SCENARIO ?= smoke
# GATEWAY_ENV is the mock gateway's failure profile:
#   GATEWAY_ENV="FAIL_5XX_RATE=0.3 DROP_RATE=0.1" make up
GATEWAY_ENV ?=
# GRADE_ARGS goes to the harness:
#   make scenario SCENARIO=baseline GRADE_ARGS="--events 10000 --rps 100 --users 500"
GRADE_ARGS ?=
# KILL_AT is how many seconds into a run the crash scenario kills the service.
KILL_AT ?= 30
# The knobs the adversarial profile needs; the challenge's "make adversarial" prints them too.
ADVERSARIAL_ENV = FAIL_5XX_RATE=0.3 DROP_RATE=0.1

# check-deps names what is missing before a scenario starts.
check-deps:
	@missing=; \
	for tool in go python3 docker curl; do \
		command -v $$tool >/dev/null 2>&1 || missing="$$missing $$tool"; \
	done; \
	if [ -n "$$missing" ]; then \
		echo "missing:$$missing (see README, Running it)" >&2; exit 1; \
	fi
	@docker compose version >/dev/null 2>&1 || { \
		echo "docker compose v2 is needed (see README, Running it)" >&2; exit 1; }

# ready brings up a clean stack; adversarial comes up with the failure knobs.
ready: check-deps clean
	$(MAKE) up GATEWAY_ENV="$(if $(filter adversarial,$(SCENARIO)),$(ADVERSARIAL_ENV),)"
	$(MAKE) devices

# scenario runs one profile end to end: ready, grade, record, clean.
#
#   make scenario SCENARIO=baseline GRADE_ARGS="--events 10000 --rps 100 --users 500"
scenario: ready
	$(MAKE) grade SCENARIO=$(SCENARIO)
	$(MAKE) record
	$(MAKE) clean

# crash is scenario with the service killed KILL_AT seconds in, then restarted.
crash: ready
	$(MAKE) grade SCENARIO=$(SCENARIO) & \
	  harness=$$!; \
	  for i in $$(seq 1 $(KILL_AT)); do \
	    kill -0 $$harness 2>/dev/null || break; \
	    sleep 1; \
	  done; \
	  if kill -0 $$harness 2>/dev/null; then \
	    $(MAKE) kill-service && $(MAKE) service; \
	  fi; \
	  wait $$harness
	$(MAKE) record
	$(MAKE) clean

# record keeps the provider's log and the scorecard, then re-scores after the
# drain: the harness reads its scorecard five seconds in, before the run ends.
record:
	$(MAKE) drain
	@mkdir -p $(RUN_DIR)
	@curl -s $(GATEWAY_URL)/_stats > $(RUN_DIR)/stats-$(SCENARIO).json
	@$(PYTHON) -c "import json,sys; sys.path.insert(0,'eval'); import run; \
		run.print_scorecard('$(SCENARIO), after the drain', \
		run.score(json.load(open('$(RUN_DIR)/stats-$(SCENARIO).json'))))" \
		| tee -a $(RUN_DIR)/grade-$(SCENARIO).txt

# service starts the service alone, so the provider's log survives a restart.
service:
	@$(MAKE) build
	@if [ -f $(RUN_DIR)/service.pid ] && kill -0 $$(cat $(RUN_DIR)/service.pid) 2>/dev/null; then \
		echo "the service is already up"; \
	elif curl -s -m 2 -o /dev/null $(SERVICE_URL)/ 2>/dev/null; then \
		echo "something else is listening on $(SERVICE_URL); stop it first" >&2; \
		exit 1; \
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

# kill-service kills the service with SIGKILL, and fails if there is none.
kill-service:
	@if [ -f $(RUN_DIR)/service.pid ] && kill -0 $$(cat $(RUN_DIR)/service.pid) 2>/dev/null; then \
		kill -9 $$(cat $(RUN_DIR)/service.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/service.pid; \
		echo "the service was killed"; \
	else \
		echo "there is no service to kill" >&2; exit 1; \
	fi

# up starts the database, the gateway and the service in the background.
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
	$(MAKE) service

# down stops the stack; the volume stays, so the last run's rows stay too.
down:
	-@if [ -f $(RUN_DIR)/service.pid ]; then \
		kill $$(cat $(RUN_DIR)/service.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/service.pid; \
	fi
	-@pkill -f "[b]in/teton" 2>/dev/null || true
	-@if [ -f $(RUN_DIR)/gateway.pid ]; then \
		kill $$(cat $(RUN_DIR)/gateway.pid) 2>/dev/null || true; \
		rm -f $(RUN_DIR)/gateway.pid; \
	fi
	-@pkill -f "[m]ock_gateway/server.py" 2>/dev/null || true
	docker compose down

# clean stops everything and wipes the database: the next run starts empty.
clean: down
	$(MAKE) compose-down

# devices registers the devices the harness needs: the service only delivers
# to devices registered through POST /devices.
devices:
	$(PYTHON) register_devices.py --target $(SERVICE_URL)

# drain waits for the delivery queue to be empty: the scorecard counts every
# pair in the provider's log, so an open row from an earlier run lands in the
# next run's scorecard. It reads delivery_queue_depth from the service's
# /metrics, refreshed every 5 s; a service with no such metric is skipped.
drain:
	@for i in $$(seq 1 600); do \
		depth=$$(curl -s -m 2 $(SERVICE_URL)/metrics | awk '/^delivery_queue_depth /{print $$2}'); \
		if [ -z "$$depth" ]; then echo "no queue metric on $(SERVICE_URL), skipping the drain"; exit 0; fi; \
		if [ "$$depth" = "0" ]; then \
			if [ $$i -gt 1 ]; then echo "the delivery queue is empty"; fi; \
			exit 0; \
		fi; \
		if [ $$i -eq 1 ]; then echo "waiting for the delivery queue to drain..."; fi; \
		if [ $$((i % 5)) -eq 1 ]; then echo "  $$depth rows still open"; fi; \
		sleep 1; \
	done; \
	echo "the delivery queue did not drain in 600s" >&2; exit 1

# grade runs the scenario through the harness in eval/ and prints its scorecard.
grade: drain
	@mkdir -p $(RUN_DIR)
	@PYTHONUNBUFFERED=1 $(PYTHON) eval/run.py $(SCENARIO) $(GRADE_ARGS) --target $(SERVICE_URL) | tee $(RUN_DIR)/grade-$(SCENARIO).txt
	@grep -qE "delivery_rate +0\.00%" $(RUN_DIR)/grade-$(SCENARIO).txt && \
		echo "delivery_rate 0 % means the harness registered no devices: run 'make devices' and repeat" || true

build:
	go build -o bin/teton ./cmd/teton

# run builds first and runs the binary: `go run` leaves a wrapper process that
# outlives its child and keeps the port bound after a kill -9.
run: build
	DATABASE_URL=$(DATABASE_URL) ./bin/teton

test:
	go test -race -shuffle=on -count=1 ./...

# The tests open their own pools, so the service must not share the server.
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
