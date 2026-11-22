## tandem-inbox-cli marks summary

Show the state of a consumer name's marks

### Synopsis

Shows the state of a consumer name's inbox at a glance: how many marks it has, how many were written in the last minute, when the latest was written, the same per source and stream, the highest offset applied on each partition, and the latest operation. With --watch it becomes a live dashboard, redrawn every --interval until interrupted, with the writes of the last minute as bars and how fast each partition's offset moves. The server reads every mark of the consumer name for each summary, so the interval is 5s by default. When every reading fails for --error-timeout (30s by default), the watch gives up with the last error.

```
tandem-inbox-cli marks summary [flags]
```

### Options

```
      --consumer string          the consumer name (by default the Kafka consumer group)
      --error-timeout duration   how long --watch retries while every reading fails before it gives up; 0 retries until Ctrl+C (default 30s)
  -h, --help                     help for summary
      --interval duration        how often --watch reads the summary (default 5s)
      --watch                    redraw the summary every --interval until interrupted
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

