# tandem-relay

The prebuilt standalone relay: a Spring Boot application that runs the relay and, optionally, the
Admin API, shipped as a container image and an executable jar. Use it when the relay should run apart
from your application.

It is versioned on its own, with tags of the form `relay-v<version>`, and each release states the
Tandem library version it contains. The image is `ghcr.io/alirux/tandem-relay`.

## Documentation

- [The Relay Image](../../guide/relay-image.md): roles, ports, probes, configuration, replicas.
- [LLD-relay](../../docs/LLD-relay.md): the design.
- [docker-compose.example.yml](docker-compose.example.yml): an example deployment.
