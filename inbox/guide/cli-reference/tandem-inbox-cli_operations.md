## tandem-inbox-cli operations

Read the audit trail of the operations on the marks

```
tandem-inbox-cli operations
```

### Options

```
  -h, --help   help for operations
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

* [tandem-inbox-cli](tandem-inbox-cli.md): Read and act on the high-water marks of Tandem Inbox
* [tandem-inbox-cli operations list](tandem-inbox-cli_operations_list.md): List the operations made on the marks of a consumer name, newest first

