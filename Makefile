.PHONY: up down create-topics produce consume lag

up:
	docker compose up -d

down:
	docker compose down -v

create-topics:
	bash scripts/create-topics.sh

produce:
	bash scripts/produce-test-data.sh

consume:
	docker compose up consumer

lag:
	bash scripts/consumer-lag.sh
