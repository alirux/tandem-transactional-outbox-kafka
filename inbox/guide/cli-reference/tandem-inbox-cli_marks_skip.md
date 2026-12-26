## tandem-inbox-cli marks skip

Skip one event of an aggregate

### Synopsis

Refuses --event-id from now on, so that the retrying consumer sees the event as an ordinary duplicate and moves on. The mark stays where it is: the other events of the aggregate are applied as before. The event's effect is never applied: to apply it later, reset the marks from its id and move the offsets back. Runs while the consumer runs. Asks for confirmation on a terminal; elsewhere it needs --yes.

```
tandem-inbox-cli marks skip [flags]
```

### Options

```
      --aggregate-id string   the aggregate's id, as the consumer read it
      --consumer string       the consumer name (by default the Kafka consumer group)
      --event-id int          the ce_id of the event to skip
  -h, --help                  help for skip
      --reason string         why, written in the audit trail
      --source string         the producer's ce_source, as the consumer read it
      --stream string         the stream the consumer read (by default the topic)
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

