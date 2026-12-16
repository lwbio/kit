# Event publishing

Publishers can send events directly or stage them for delivery after a transaction commits.

## Language

**Publisher readiness**:
A Publisher is ready when it can accept direct publications and its predeclared exchanges are available. A Publisher using the Outbox can start before it is ready.

**Draining**:
The Publisher has stopped accepting new direct publications. Previously accepted publications and deliveries already claimed by its relay can still finish.

**Closed**:
The Publisher has permanently ended direct publishing and relinquished its use of the shared connection. An enabled Outbox can still accept transactional writes unless it is configured for relay only.

**Write-only Outbox**:
An Outbox that accepts transactional writes and leaves delivery to a separate relay. Its Publisher can still send events directly.
_Avoid_: Write-only Publisher
