.PHONY: up etl validate olap run-all down clean

up:
	docker compose up -d --build sqlserver localstack db_init

etl:
	docker compose run --rm etl_runner

validate:
	bash -c 'set -a && source .env && set +a && docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U "$$MSSQL_USER" -P "$$MSSQL_SA_PASSWORD" -d "$$MSSQL_DB" -C -N -b -i /tests/validate.sql'

olap:
	bash -c 'set -a && source .env && set +a && docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U "$$MSSQL_USER" -P "$$MSSQL_SA_PASSWORD" -d "$$MSSQL_DB" -C -N -b -i /tests/olap_queries.sql'

run-all:
	bash ./run_all.sh

down:
	docker compose down

clean:
	docker compose down -v --remove-orphans
