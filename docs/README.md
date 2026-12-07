# Project documentation

This documentation describes the behavior implemented in the repository. It is not a deployment or production-readiness claim.

## Pages

- [Architecture](architecture.md): runtime components, module map, registered IGDB entities, and database responsibilities.
- [Data flow and recovery](data-flow.md): RAW and ANALYTICS processing, checkpoint semantics, replay ordering, and failure boundaries.
- [Development guide](development.md): local setup, configuration, running services and tests, and extending the model set.

## Existing diagrams

- [Global architecture plan](GLOBAL%20ARCHITECTURE%20PLAN.drawio)
- [RAW layer schema](schema/RAW_LAYER_SCHEMA.drawio)

The diagrams are supporting artifacts; when they differ from the code or this documentation, the implementation is authoritative.
