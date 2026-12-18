
build:
	go build ./cmd/anti-interrupt

what_the_make_doin:
	@printf "make get_deps:\t download required dependencies\nmake build:\t compile project\nmake schema:\t regenerate schema.cql from cql/\nmake fault-one|fault-two|fault-netem: fault demo (scripts/failure-demo.sh)\nmake stress:\t baseline + users_per_room sweep, results table\nmake run:\t It doesn't run, target the binary explicitly"

# Regenerate schema.cql (single-file schema for cqlsh) from cql/ migrations
schema:
	./scripts/gen-schema.sh

# Fault-tolerance demo against the compose cluster (scripts/failure-demo.sh; needs make build)
fault-one:
	./scripts/failure-demo.sh one-down

fault-two:
	./scripts/failure-demo.sh two-down

fault-netem:
	./scripts/failure-demo.sh netem

# Stress test: baseline + users_per_room sweep, one results table (scripts/stress.sh; needs make build)
stress:
	./scripts/stress.sh

cqlsh:
	docker exec -it cass1 cqlsh

connect:
	docker exec -it cass1 cqlsh -k anti_interrupt

get_deps:
	go mod download

run:
	@echo "Make makes it difficult to pass arguments. Just run ./anti-interrupt"
