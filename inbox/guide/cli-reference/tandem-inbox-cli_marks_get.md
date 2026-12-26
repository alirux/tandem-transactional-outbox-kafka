## tandem-inbox-cli marks get

Show the mark of one aggregate

### Synopsis

Shows the mark of one aggregate for one consumer name: the highest event id applied, the last ids applied or skipped, the ids skipped above the mark when there are any, the broker position of the last applied record and the time of the mark's last write. With --watch it is redrawn every --interval until interrupted: how a reprocessing is followed, the mark climbing back from the reset point. When every reading fails for --error-timeout (30s by default), the watch gives up with the last error.

```
tandem-inbox-cli marks get [flags]
```

### Options

```
      --aggregate-id string      the aggregate's id, as the consumer read it
      --consumer string          the consumer name (by default the Kafka consumer group)
      --error-timeout duration   how long --watch retries while every reading fails before it gives up; 0 retries until Ctrl+C (default 30s)
  -h, --help                     help for get
      --interval duration        how often --watch reads the mark (default 2s)
      --source string            the producer's ce_source, as the consumer read it
      --stream string            the stream the consumer read (by default the topic)
      --watch                    redraw the mark every --interval until interrupted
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

