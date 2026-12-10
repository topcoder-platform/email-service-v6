# email-service-v6 — API and Swagger reference

Email delivery is driven by Kafka. The HTTP interface provides dependency health at /v6/email/healthcheck. The service README defines the message and delivery contracts. The [Bus API Swagger UI](https://api.topcoder.com/v6/bus/api-docs/) covers upstream HTTP publication.

## References and evidence

- [src/main.ts](../src/main.ts) · [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts)
