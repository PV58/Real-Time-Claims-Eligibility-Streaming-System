.PHONY: up down logs

up:
\tdocker compose -f infra/docker-compose/docker-compose.yml up -d

down:
\tdocker compose -f infra/docker-compose/docker-compose.yml down

logs:
\tdocker compose -f infra/docker-compose/docker-compose.yml logs -f

