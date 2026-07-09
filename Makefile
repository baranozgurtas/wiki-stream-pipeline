# Convenience wrapper around docker compose for the streaming pipeline stack.
# Requires Docker with the compose plugin (docker compose ...).

COMPOSE := docker compose

.PHONY: help up down restart logs ps health create-topics list-topics schema psql console clean

help:
	@echo "Targets:"
	@echo "  up             Build (if needed) and start the stack in the background"
	@echo "  down           Stop the stack (keeps volumes/data)"
	@echo "  restart        Recreate the stack"
	@echo "  logs           Follow logs for all services"
	@echo "  ps             Show service status"
	@echo "  health         Show Redpanda cluster health"
	@echo "  create-topics  Create recent-changes (3 partitions) and DLQ (1 partition)"
	@echo "  list-topics    List Kafka topics"
	@echo "  schema         (Re)apply the app schema DDL to the running Postgres"
	@echo "  psql           Open a psql shell on the app database"
	@echo "  console        Print the Redpanda Console URL"
	@echo "  clean          Stop the stack AND delete volumes (destroys data)"

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

restart:
	$(COMPOSE) down && $(COMPOSE) up -d --build

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

health:
	$(COMPOSE) exec redpanda rpk cluster health

create-topics:
	$(COMPOSE) exec redpanda rpk topic create recent-changes -p 3 -r 1
	$(COMPOSE) exec redpanda rpk topic create recent-changes.dlq -p 1 -r 1

list-topics:
	$(COMPOSE) exec redpanda rpk topic list

schema:
	$(COMPOSE) exec -T postgres psql -U $${POSTGRES_USER:-wikistream} -d $${POSTGRES_DB:-wikistream} < postgres/init/01-schema.sql

psql:
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER:-wikistream} -d $${POSTGRES_DB:-wikistream}

console:
	@echo "Redpanda Console: http://localhost:8080"

clean:
	$(COMPOSE) down -v
