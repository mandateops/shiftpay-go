# ShiftPay

> [!WARNING]
> This repository is an example for testing money flows with MandateOps. It contains deliberately injected faults and is not intended for production use. Do not deploy it or use it to move real money.

ShiftPay is a Go reference backend for approved worker payments. The source and tests cover maker-checker approval, held unknown outcomes, reconciliation, double-entry ledgering, idempotency, webhook verification, and tenant isolation. External integrations are stand-ins.

## Requirements

- Go 1.26.0 with the toolchain selected by `go.mod`.
- Docker with Compose v2 for the development stack.

## Quick start

```sh
go build ./...
```

The development stack is defined in `deployments/compose.yaml`; it requires disposable test credentials and binds the API to `127.0.0.1:8080`.

## Tests and CI

```sh
go test -race -count=1 ./...
```

The repository CI runs this command. The integration tests use PostgreSQL configured by `TEST_DATABASE_URL`; the Compose database can be used for local testing.

To run the full suite locally with the Compose database:

```sh
export PAYSTACK_SECRET_KEY=sk_test_local_only_change_me
docker compose -f deployments/compose.yaml up -d db
trap 'docker compose -f deployments/compose.yaml down -v' EXIT
TEST_DATABASE_URL=postgres://shiftpay:shiftpay@127.0.0.1:55434/shiftpay go test -race -count=1 ./...
```

The database is exposed only on loopback at port `55434` for this local test path.

### Commit hooks

Install the repository hook path once per clone:

```sh
git config core.hooksPath .githooks
```

The pre-commit hook runs `gofmt` and `go vet ./...`.

The review tests exercise negative controls for held unknown outcomes, reconciliation, webhook ordering, poisoned notifications, idempotency-key ownership, disabled manual deposits, and authentication boundaries. They demonstrate the behavior encoded by the tests; they do not establish production readiness.

## Limitations

- The integrations are stand-ins and the example is not a financial service or a payroll-tax calculator.
- The test suite depends on PostgreSQL and scripted provider behavior; it does not cover every database, network, or provider failure mode.
- Configuration, secrets, deployment, monitoring, and compliance controls are outside this repository.

## API

`openapi.yaml` describes the HTTP API. Amounts are integer cents represented as strings.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
