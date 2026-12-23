# Stash

Stash is a small, in-memory key-value server written with Go's standard library.

## Run the server

From this directory, start the server:

```powershell
go run .
```

It listens on TCP port `6380`. Leave this terminal open.

## Run the test client

In a second PowerShell terminal, run:

```powershell
go run ./cmd/client
```

Enter one command per line:

```text
SET greeting hello from Stash
GET greeting
DEL greeting
```

The client prints one response per command. Press Ctrl+Z, then Enter, to end input in PowerShell.

## Protocol

- `SET key value` stores the value; values may contain spaces. Response: `OK`.
- `GET key` returns `VALUE value` or `NOT_FOUND`.
- `DEL key` returns `DELETED` or `NOT_FOUND`.
- Invalid or unknown commands return an `ERR` response.

## Tests

Run all tests with:

```powershell
go test ./...
```

On supported Windows/amd64 setups, also run the race detector:

```powershell
go test -race ./...
```
