# email-service-v6 — Data flow and classification

## Personally identifiable information (PII)

**Email content and recipients.** Messages can include recipient addresses and names, CC and BCC lists, personalized text or template data, and attachments. An attachment may itself be a document containing PII. The worker stores the normalized payload and recipients in the EmailAttempt table and sends the message to SendGrid. [schema.prisma](../prisma/schema.prisma) · [README.md](../README.md)

**Delivery history.** Provider message IDs, attempt times and status can be linked back to a recipient through the attempt record. Limit access to retries and delivery evidence, and omit addresses, message bodies and attachments from general diagnostics. [sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts)

## Data in motion

Decode the bus envelope or legacy payload, validate recipients, resolve the template and persist a PENDING attempt. Send to the provider, record SUCCESS or FAILED and emit a sent event for correlated accepted mail. The scheduler retries eligible FAILED rows within its window.

| Boundary | Data or operation | Handling |
| --- | --- | --- |
| Business data | Recipient addresses, template variables, provider message identifiers and attempt records | Restricted correspondence. |
| Email attempt table | Normalized recipients and payload, status, retry count and message identifier | Restrict access to stored correspondence and replay tooling. |
| SendGrid and correlated sent events | Message content goes to the provider. Correlation metadata identifies accepted sends. | Retain delivery proof without duplicating message content in diagnostics. |
| Diagnostic record | Time, operation, status and redacted correlation reference | Internal operational data. Restrict access to any identifier that can be joined back to a person. |
| Authentication boundary | Credentials, tokens and signed capabilities used by this workload | Restricted. Keep values out of URLs shared for support, exports and scan evidence. |

## Persistence and disclosure

The business caller is a producer on an authorized topic. The worker uses its broker identity, database credentials and SendGrid credential across three distinct boundaries.

Use the classifications above as engineering handling guidance. The data owner supplies the applicable retention period and deletion schedule for each production store and export.

## References and evidence

- [prisma/schema.prisma](../prisma/schema.prisma) · [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts) · [src/shared/modules/email-processing/sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts) · [src/shared/modules/email-retry/email-retry-scheduler.service.ts](../src/shared/modules/email-retry/email-retry-scheduler.service.ts)
- [Architecture diagram](runbook-02-architecture.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
