## tandem-inbox-cli marks delete

Delete every mark of a consumer name

### Synopsis

Removes every mark of a consumer name, for the cleanup after a rebuild under a new name. A consumer that reads again under this name applies every event it receives as new.

Every instance of the consumer must be stopped first. On a terminal the CLI sends the dry run, shows how many marks would be removed and when they were last written, and asks; elsewhere --yes states that the consumer is stopped. --dry-run only counts.

```
tandem-inbox-cli marks delete [flags]
```

### Options

```
      --consumer string   the consumer name
      --dry-run           only count the marks the delete would remove
  -h, --help              help for delete
      --reason string     why, written in the audit trail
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

* [tandem-inbox-cli marks](tandem-inbox-cli_marks.md): Read and act on the high-water marks of a consumer name

