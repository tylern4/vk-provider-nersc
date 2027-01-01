BINARY_NAME=vk-nersc
NERSC_API_BACKEND ?= iri
IRI_API_ENDPOINT ?= https://api.iri.nersc.gov/api/v2
SF_API_ENDPOINT ?= https://api.nersc.gov/api/v1.2
VK_NODE_NAME ?= perlmutter-vk

all: build

tidy:
	go mod tidy

build:
	go build -o bin/$(BINARY_NAME) ./cmd/vk-nersc

test:
	go test ./...

run:
	NERSC_API_BACKEND=$(NERSC_API_BACKEND) \
	IRI_API_ENDPOINT=$(IRI_API_ENDPOINT) \
	SF_API_ENDPOINT=$(SF_API_ENDPOINT) \
	VK_NODE_NAME=$(VK_NODE_NAME) \
	./bin/$(BINARY_NAME)

clean:
	rm -rf bin
