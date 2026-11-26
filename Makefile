BINARY := bin/gondolier
GDL_BINARY := bin/gdl

.PHONY: all build build-gdl test vet run compose-up compose-down compose-test clean

all: build

build: build-gdl
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/gondolier

build-gdl:
	@mkdir -p bin
	go build -o $(GDL_BINARY) ./cmd/gdl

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
