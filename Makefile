.PHONY: build run run-debug clean test test-coverage init docker-build docker-run docker-stop \
	tools test-db test-db-down lint cover e2e fuzz check vuln image

GOLANGCI_LINT_VERSION = v2.16.0
GOVULNCHECK_VERSION   = v1.11.0

# Throwaway databases on the loopback address, with their data in memory.
POSTGRES_IMAGE     = postgres:17-alpine
MYSQL_IMAGE        = mysql:8.0.46
TEST_POSTGRES_PORT ?= 55981
TEST_MYSQL_PORT    ?= 55982
TEST_POSTGRES_NAME = gomqtt-test-postgres
TEST_MYSQL_NAME    = gomqtt-test-mysql

# The packages that .coverage-floor counts. The others are cmd, prompt and the experimental cluster.
COVER_PACKAGES = admin api auth config httpserver metrics mqtt plugin plugins plugins/dos_protection \
	plugins/webhook proxy rate storage topic
comma := ,
empty :=
space := $(empty) $(empty)
COVERPKG = $(subst $(space),$(comma),$(strip $(addprefix ./,$(COVER_PACKAGES))))

# The full commit, with -dirty when files differ from it
COMMIT = $(shell git describe --always --dirty --abbrev=40 --exclude='*')

# Build the application
build:
	go build -o gomqtt ./cmd

# Run the application
run:
	go run ./cmd

# Run the application with debug mode
run-debug:
	go run ./cmd -config=config/default.json

# Clean up binary
clean:
	rm -f gomqtt

# Run the tests. Tests that need a database are skipped without GOMQTT_TEST_*.
test:
	go test -race -shuffle=on -count=1 ./...

# Run with coverage report
test-coverage:
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out

# Create a local configuration to edit. It keeps a file that exists.
init:
	test -e config.local.json || cp config/default.json config.local.json

# Docker commands
docker-build:
	docker build -t gomqtt:latest .

docker-run:
	docker compose up -d

docker-stop:
	docker compose down

# Install the pinned tools into bin/
tools:
	GOBIN=$(CURDIR)/bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	GOBIN=$(CURDIR)/bin go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

# Start the test databases and wait until they answer
test-db:
	docker run -d --rm --name $(TEST_POSTGRES_NAME) -p 127.0.0.1:$(TEST_POSTGRES_PORT):5432 \
		--tmpfs /var/lib/postgresql/data -e POSTGRES_HOST_AUTH_METHOD=trust $(POSTGRES_IMAGE)
	docker run -d --rm --name $(TEST_MYSQL_NAME) -p 127.0.0.1:$(TEST_MYSQL_PORT):3306 \
		--tmpfs /var/lib/mysql -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=gomqtt $(MYSQL_IMAGE)
	./scripts/wait-for.sh docker exec $(TEST_POSTGRES_NAME) pg_isready -q -h 127.0.0.1 -U postgres
	./scripts/wait-for.sh docker exec $(TEST_MYSQL_NAME) mysqladmin ping --silent -h 127.0.0.1 -u root

test-db-down:
	docker stop $(TEST_POSTGRES_NAME) $(TEST_MYSQL_NAME)

# With these addresses a missing database fails the tests instead of skipping them.
cover e2e: export GOMQTT_TEST_POSTGRES ?= host=127.0.0.1 port=$(TEST_POSTGRES_PORT) user=postgres dbname=postgres sslmode=disable
cover e2e: export GOMQTT_TEST_MYSQL ?= root@tcp(127.0.0.1:$(TEST_MYSQL_PORT))/gomqtt

# An empty address would skip the tests without a failure.
NEED_DATABASES = @test -n "$$GOMQTT_TEST_POSTGRES" && test -n "$$GOMQTT_TEST_MYSQL" || \
	{ echo "GOMQTT_TEST_POSTGRES and GOMQTT_TEST_MYSQL must not be empty" >&2; exit 1; }

lint:
	@files="$$(gofmt -l .)" || exit 1; test -z "$$files" || { echo "gofmt needed:"; echo "$$files"; exit 1; }
	go vet ./...
	bin/golangci-lint run ./...
	cd e2e && go vet ./... && ../bin/golangci-lint run ./...

# Run all tests with both databases. Fails below .coverage-floor. Needs test-db.
cover:
	$(NEED_DATABASES)
	mkdir -p coverage
	go test -race -shuffle=on -count=1 -covermode=atomic -coverpkg=$(COVERPKG) -coverprofile=coverage/all.out ./...
	./scripts/coverage-floor.sh check coverage/all.out

# Test the compiled broker with the Paho client. Needs test-db.
e2e:
	$(NEED_DATABASES)
	cd e2e && go test -race -shuffle=on -count=1 ./...

fuzz:
	go test -run '^$$' -fuzz FuzzReadPacket -fuzztime 1m -fuzzminimizetime 100x ./mqtt

# The full gate, the same one that CI runs. Needs tools and test-db.
check: lint cover e2e

vuln:
	bin/govulncheck ./...
	cd e2e && ../bin/govulncheck -test ./...

image:
	docker build --label org.opencontainers.image.revision=$(COMMIT) -t gomqtt:$(COMMIT) .
