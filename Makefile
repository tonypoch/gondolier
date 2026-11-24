BINARY := bin/gondolier

.PHONY: all build test vet run compose-up compose-down compose-test clean

all: build

build:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/gondolier

test:
	go test -race -v ./...

vet:
	go vet ./...

run: build
	./$(BINARY) serve --seed

compose-up:
	docker compose up --build -d

compose-down:
	docker compose down -v

compose-test:
	docker compose -f docker-compose.yml -f docker-compose.test.yml up --build --abort-on-container-exit --exit-code-from e2e-tester
	docker compose -f docker-compose.yml -f docker-compose.test.yml down -v

clean:
	rm -rf bin data
