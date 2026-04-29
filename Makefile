.PHONY: build run-bronze run-silver run-gold run-quality run-all test clean

build:
	docker-compose build

run-bronze:
	docker-compose run --rm bronze

run-silver:
	docker-compose run --rm silver

run-gold:
	docker-compose run --rm gold

run-quality:
	docker-compose run --rm quality

run-all:
	docker-compose run --rm bronze
	docker-compose run --rm silver
	docker-compose run --rm gold
	docker-compose run --rm quality

test:
	pytest tests/ -v

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +