
build:
	go build ./cmd/anti-interrupt

what_the_make_doin:
	@printf "make get_deps:\t download required dependencies\nmake build:\t compile project\nmake schema:\t regenerate schema.cql from cql/\nmake run:\t It doesn't run, target the binary explicitly"

# Regenerate schema.cql (single-file schema for cqlsh) from cql/ migrations
schema:
	./scripts/gen-schema.sh

cqlsh:
	docker exec -it cass1 cqlsh

connect:
	docker exec -it cass1 cqlsh -k anti_interrupt

get_deps:
	go mod download

run:
	@echo "Make makes it difficult to pass arguments. Just run ./anti-interrupt"
