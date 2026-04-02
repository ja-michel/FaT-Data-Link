**MVP Architecture Checklist**  
The building blocks of a reliable data sync system:
- [The UI Simulator ](./src/jam/fatdl/client/ui.py): To drive traffic and test the "Rebase" logic.
- [The Postgres Schema](./tests/infra/schema.sql): To hold the State, Audit Log, and Outbox.
- [The System Consumer](./src/jam/fatdl/server/consumer.py): To handle business logic, concurrency (Versions), and idempotency (Correlation IDs).
- [The Relay](./src/jam/fatdl/server/relay.py): To ensure the UI always gets its answer. Processes the outbox. Ensures at-leat-once delivery to the UI.

---
By using the Base Version + Correlation id + Transactional Outbox to guarantee:
- Zero Data Loss: No update is ever accidentally overwritten.
- Consistent UI: The UI is always forced to stay in sync with the DB.
- Auditability: Every step is tracked in your Kafka logs and DB audit tables.
---

**Handling the Cumulative Nature**  
The server handles messages in Full Document Overwrite ("PUT" approach) mode. Trust the UI's state and overwrite the row entirely. This is simplest but risky if two different UI modules edit different fields.

---
**Versions and Idempotency**
- Versioning: Each request includes a version number. The server checks this against the DB. If the version is outdated, it rejects the update. This prevents lost updates and ensures the UI is always working with the latest data. The version effectively tracks data version.
- Correlation IDs (Intent): Each request includes a unique correlation ID. The server uses this to track  requests and ensure idempotency. If a request with the same correlation ID is received again (e.g., due to a retry), the consumer can recognize it and avoid processing it multiple times, preventing duplicate updates. The correlationId tracks request version.

---
**Testing**  
Start the infrastructure:  
`cd tests/infra/ && docker compose up --force-recreate --build`

Run the UI Simulator:
`uv run src/jam/client/ui.py` 

Run the consumer:
`uv run scripts/consumer.py`

Run the relay:
`uv run scripts/relay.py`

Shutdown:  
`docker compose down --volumes --remove-orphans`
