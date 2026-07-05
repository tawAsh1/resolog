# Minimal Makefile. Currently just wires up the LocalStack integration tests;
# day-to-day development uses `go build`/`go test` directly.

# Community edition, pinned by digest so `latest`/`stable` drifting onto a
# license-gated image (as the unified LocalStack image now does by default)
# can't silently break this target. Bump deliberately when needed.
LOCALSTACK_IMAGE := localstack/localstack@sha256:b279c01f4cfb8f985a482e4014cabc1e2697b9d7a6c8c8db2e40f4d9f93687c7
LOCALSTACK_CONTAINER := resolog-localstack
LOCALSTACK_PORT := 4566

.PHONY: integration-test
integration-test:
	docker run -d --rm --name $(LOCALSTACK_CONTAINER) \
		-p $(LOCALSTACK_PORT):4566 \
		-e SERVICES=logs,stepfunctions,sts,cloudformation,iam \
		$(LOCALSTACK_IMAGE)
	@echo "waiting for LocalStack to become healthy..."
	@for i in $$(seq 1 30); do \
		if curl -fs http://localhost:$(LOCALSTACK_PORT)/_localstack/health >/dev/null 2>&1; then \
			echo "LocalStack is up"; \
			break; \
		fi; \
		if [ $$i -eq 30 ]; then \
			echo "LocalStack did not become healthy in time"; \
			docker logs $(LOCALSTACK_CONTAINER) || true; \
			docker stop $(LOCALSTACK_CONTAINER) >/dev/null 2>&1 || true; \
			exit 1; \
		fi; \
		sleep 2; \
	done
	AWS_ENDPOINT_URL=http://localhost:$(LOCALSTACK_PORT) \
	AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test \
	AWS_DEFAULT_REGION=us-east-1 \
	AWS_REGION=us-east-1 \
	go test -tags integration -v -count=1 ./integration/... ; \
	status=$$?; \
	docker stop $(LOCALSTACK_CONTAINER) >/dev/null 2>&1 || true; \
	exit $$status
