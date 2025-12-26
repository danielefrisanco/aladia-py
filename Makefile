.PHONY: test unit-test integration-test shell logs up down

# Run all tests inside the running container
test:
	docker compose exec -u root transformer-service python3 -m pytest tests/

# Start the whole pipeline
up:
	docker compose up -d

# Stop the pipeline and clean up volumes
down:
	docker compose down -v

# View logs for the transformer
logs:
	docker compose logs -f transformer-service

# Get a shell inside the transformer (great for debugging)
shell:
	docker compose exec transformer-service /bin/bash

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type d -name ".pytest_cache" -exec rm -rf {} +

demo:
	docker exec -it aladia-transformer python3 demo_queries.py
