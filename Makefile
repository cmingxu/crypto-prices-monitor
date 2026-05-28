.PHONY: build-web build-linux-amd64 deploy clean

BINARY ?= crypto-prices-monitor
DIST_DIR ?= dist
WEB_DIR ?= web

build-web:
	cd $(WEB_DIR) && npm install && npm run build

build-linux-amd64: build-web
	mkdir -p $(DIST_DIR)
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -tags embed -o $(DIST_DIR)/$(BINARY) .

DEPLOY_DEST ?= dev:crypto-prices-monitor
deploy: build-linux-amd64
	scp $(DIST_DIR)/$(BINARY) $(DEPLOY_DEST)

clean:
	rm -rf $(DIST_DIR)
