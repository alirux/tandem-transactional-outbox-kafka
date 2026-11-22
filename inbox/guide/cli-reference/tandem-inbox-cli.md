## tandem-inbox-cli

Read and act on the high-water marks of Tandem Inbox

### Synopsis

Read and act on the high-water marks of Tandem Inbox

Copyright 2026 Alberto Lirussi
Licensed under the Apache License, Version 2.0 (the "License"); you may not use this
software except in compliance with the License. You may obtain a copy of the License at
http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, this software is distributed
on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
implied. See the License for the specific language governing permissions and limitations.

### Options

```
      --api-key string       API key (or set TANDEM_INBOX_ADMIN_API_KEY)
      --base-url string      Admin API base URL (required; or set TANDEM_INBOX_ADMIN_URL)
      --ca-cert string       PEM file to verify the server against (or set TANDEM_INBOX_ADMIN_CA_CERT)
      --header stringArray   extra request header 'Name: value' (repeatable)
  -h, --help                 help for tandem-inbox-cli
      --insecure             skip TLS certificate verification
      --output string        output format: human or json (default "human")
      --timeout duration     per-request timeout; 0 disables it (default 1m0s)
      --token string         bearer token (or set TANDEM_INBOX_ADMIN_TOKEN)
      --yes                  confirm skip, reset and delete without prompting; for reset and delete, state that the consumer is stopped
```

### SEE ALSO

* [tandem-inbox-cli completion](tandem-inbox-cli_completion.md): Generate a shell autocompletion script
* [tandem-inbox-cli marks](tandem-inbox-cli_marks.md): Read and act on the high-water marks of a consumer name
* [tandem-inbox-cli operations](tandem-inbox-cli_operations.md): Read the audit trail of the operations on the marks

