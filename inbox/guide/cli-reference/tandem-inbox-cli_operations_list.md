## tandem-inbox-cli operations list

List the operations made on the marks of a consumer name, newest first

### Synopsis

Lists every skip, reset and delete made on the marks of a consumer name, through the Admin API, the Java API or the Spring recoverer, newest first, with who made it and why. A page that has a next one ends with the --cursor to read it; pages are never followed by themselves.

```
tandem-inbox-cli operations list [flags]
```

### Options

```
      --consumer string   the consumer name
      --cursor string     the cursor a previous page ended with
  -h, --help              help for list
      --limit int32       the largest number of operations in the page, 1 to 500 (default 50)
```

### Options inherited from parent commands

```
      --api-key string       API key (or set TANDEM_INBOX_ADMIN_API_KEY)
      --base-url string      Admin API base URL (required; or set TANDEM_INBOX_ADMIN_URL)
      --ca-cert string       PEM file to verify the server against (or set TANDEM_INBOX_ADMIN_CA_CERT)
      --header stringArray   extra request header 'Name: value' (repeatable)
      --insecure             skip TLS certificate verification
      --output string        output format: human or json (default "human")
      --timeout duration     per-request timeout; 0 disables it (default 1m0s)
      --token string         bearer token (or set TANDEM_INBOX_ADMIN_TOKEN)
      --yes                  confirm skip, reset and delete without prompting; for reset and delete, state that the consumer is stopped
```

### SEE ALSO

* [tandem-inbox-cli operations](tandem-inbox-cli_operations.md): Read the audit trail of the operations on the marks

