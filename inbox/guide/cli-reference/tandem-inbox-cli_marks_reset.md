## tandem-inbox-cli marks reset

Reset marks so that events are applied again

### Synopsis

Lowers to --from-id minus one every selected mark above it, so that the events from --from-id on are applied again once the offsets are moved back. Selects a source, optionally narrowed to a stream, optionally to one aggregate of it. Undoes the skips from --from-id on. Never raises a mark.

Every instance of the consumer must be stopped first. On a terminal the CLI sends the dry run, shows how many marks would be changed and when they were last written, and asks; elsewhere --yes states that the consumer is stopped. --dry-run only counts.

```
tandem-inbox-cli marks reset [flags]
```

### Options

```
      --aggregate-id string   the aggregate's id, as the consumer read it
      --consumer string       the consumer name (by default the Kafka consumer group)
      --dry-run               only count the marks the reset would change
      --from-id int           the first event id to apply again
  -h, --help                  help for reset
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

