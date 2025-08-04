build:
	cargo build --release

up: build
	docker compose up --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

restart: down up
