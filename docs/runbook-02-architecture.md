# email-service-v6 — Architecture diagram

Consumes Kafka delivery requests, persists each attempt and dispatches transactional email through SendGrid. A process-local scheduler handles eligible failed attempts.

```mermaid
flowchart LR
    inputNode["Kafka email requests"] -.->|"consume"| serviceNode["email-service-v6 on ECS"]
    serviceNode -->|"record delivery attempt"| dep0["PostgreSQL"]
    serviceNode -->|"submit normalized email"| dep1["SendGrid"]
    serviceNode -.->|"publish correlated acceptance"| dep2["Kafka"]
```

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

## References and evidence

- [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts) · [src/shared/modules/email-processing/sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts) · [src/shared/modules/email-retry/email-retry-scheduler.service.ts](../src/shared/modules/email-retry/email-retry-scheduler.service.ts)
- [Production target selection](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod.json)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/email-service-v6/deploy/prod-baseline.json)
