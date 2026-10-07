.PHONY: build-dex build-wallets run-dex run-wallets clean

# Билд парсера PumpFun (DEX)
build-dex:
	@echo "Building DEX Observer..."
	@go build -o bin/observer-dex cmd/observer-dex/main.go

# Билд парсера кошельков (Webhooks)
build-wallets:
	@echo "Building Wallet Observer..."
	@go build -o bin/observer-wallets cmd/observer-wallets/main.go

run-dex: build-dex
	@./bin/observer-dex

run-wallets: build-wallets
	@./bin/observer-wallets

clean:
	@rm -rf bin/