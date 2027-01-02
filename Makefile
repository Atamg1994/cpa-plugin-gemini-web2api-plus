GOOS ?= $(shell go env GOOS)
GOARCH ?= $(shell go env GOARCH)

ifeq ($(GOOS),darwin)
	EXT := .dylib
else ifeq ($(GOOS),windows)
	EXT := .dll
else
	EXT := .so
endif

OUT_DIR := dist/plugins/$(GOOS)/$(GOARCH)
OUT_FILE := $(OUT_DIR)/gemini-web2api-plus$(EXT)
CPA_PLUGIN_DIR ?= $(HOME)/.cli-proxy-api/plugins/$(GOOS)/$(GOARCH)

SPIDERMONKEY_DIR ?= $(CURDIR)/spidermonkey

.PHONY: all build test install clean

all: build

build:
	mkdir -p $(OUT_DIR)
	CGO_ENABLED=1 \
	CGO_CPPFLAGS="-I$(SPIDERMONKEY_DIR)/include $(CGO_CPPFLAGS)" \
	CGO_LDFLAGS="-L$(SPIDERMONKEY_DIR)/lib $(CGO_LDFLAGS)" \
	go build -trimpath -ldflags="-s -w" -buildmode=c-shared -o $(OUT_FILE) ./cmd/gemini-web2api-plugin

test:
	CGO_ENABLED=1 \
	CGO_CPPFLAGS="-I$(SPIDERMONKEY_DIR)/include $(CGO_CPPFLAGS)" \
	CGO_LDFLAGS="-L$(SPIDERMONKEY_DIR)/lib $(CGO_LDFLAGS)" \
	go vet ./... && go test -v ./...

install: build
	mkdir -p "$(CPA_PLUGIN_DIR)"
	cp -f $(OUT_FILE) "$(CPA_PLUGIN_DIR)/gemini-web2api-plus$(EXT)"

clean:
	rm -rf dist
