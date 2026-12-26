## tandem-inbox-cli marks

Read and act on the high-water marks of a consumer name

### Synopsis

Read the mark of an aggregate or the state of a consumer name's marks, skip a poison event, reset marks to reprocess events, or delete every mark of a consumer name. Every write is recorded with its reason and the operator the Admin API authenticated.

```
tandem-inbox-cli marks
```

### Options

```
  -h, --help   help for marks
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
* [tandem-inbox-cli marks delete](tandem-inbox-cli_marks_delete.md): Delete every mark of a consumer name
* [tandem-inbox-cli marks get](tandem-inbox-cli_marks_get.md): Show the mark of one aggregate
* [tandem-inbox-cli marks reset](tandem-inbox-cli_marks_reset.md): Reset marks so that events are applied again
* [tandem-inbox-cli marks skip](tandem-inbox-cli_marks_skip.md): Skip one event of an aggregate
* [tandem-inbox-cli marks summary](tandem-inbox-cli_marks_summary.md): Show the state of a consumer name's marks

