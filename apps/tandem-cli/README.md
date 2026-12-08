<div align="center">

<img src="docs/tandem-cli-logo.png" alt="Tandem CLI logo" width="200" />

# tandem-cli

</div>

A command line client for Tandem's [Admin API](../../guide/admin-api.md): inspect the outbox, find
messages, replay or discard them, and look at or control the relay, from a terminal or a shell script.
It is a single executable with no runtime to install, and it only talks to the Admin API, never to the
database.

It is versioned on its own, with tags of the form `cli-v<version>`: what it depends on is the Admin
API's major version, not the library's release. Binaries for each platform are attached to those
[GitHub Releases](https://github.com/alirux/tandem-transactional-outbox-kafka/releases).

## Documentation

- [Command Line guide](../../guide/cli.md): installing, connecting, every command, scripting.
- [Command reference](docs/cli/tandem-cli.md): generated from the commands themselves.
- [LLD-cli](../../docs/LLD-cli.md): the design.

Building and testing it from source is in
[CONTRIBUTING](../../.github/CONTRIBUTING.md#building-and-testing).
