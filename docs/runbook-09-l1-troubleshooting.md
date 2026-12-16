# email-service-v6 — L1 troubleshooting guide

## Initial triage

1. Record the UTC onset, affected operation, observed status and scope of impact. Identify the last successful request or event without collecting its payload.
2. Compare desired and running ECS task counts, deployment events and the latest task probe for `/v6/email/healthcheck`. Determine whether the first failure coincided with a new task revision.
3. Count attempts by PENDING, SUCCESS and FAILED and inspect retry age. Join a case to SendGrid by correlation or provider message identifier, keeping addresses and template payloads restricted.

## Attempt remains pending or mail appears twice

A process exit after provider acceptance can leave PENDING state. Check provider acceptance and correlation ID before resending. Avoid overlapping retry schedulers during recovery.

If the affected state remains ambiguous, escalate to the service on-call with the revision, time window, correlation reference and dependency observations. Route suspected disclosure or incorrect authorization to Security through the restricted incident channel. Leave write retries, replay and rollback with the incident owner.

## Read-only ECS triage

With the production account and region selected, obtain the cluster and service from the linked target. This query returns rollout counts without fetching task environment values.

```bash
aws ecs describe-services --cluster "$ECS_CLUSTER" --services "$ECS_SERVICE" \
  --query 'services[].{desired:desiredCount,running:runningCount,pending:pendingCount,deployments:deployments[].[status,rolloutState,runningCount,desiredCount]}'
```

A healthy primary deployment with continuing business failures directs the investigation to the request or consumer path. Repeated task starts or a failed rollout directs it to the service events, stopped reason and application log stream.

## References and evidence

- [Production task probe](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod-healthcheck.json)
- [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts) · [src/shared/modules/email-processing/sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts) · [src/shared/modules/email-retry/email-retry-scheduler.service.ts](../src/shared/modules/email-retry/email-retry-scheduler.service.ts)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Production target selection](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod.json)
