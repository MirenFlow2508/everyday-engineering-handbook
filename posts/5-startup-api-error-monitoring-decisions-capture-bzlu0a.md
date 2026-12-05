# 5 Startup API Error Monitoring Decisions — Capture Shipment Exceptions Without Replay

A logistics startup can keep exception monitoring simple, but attributing the cost of an AI agent that retries shipment decisions requires a separate accounting discipline. Short answer: capture exceptions, search and resolve error groups, and maintain an application-owned record of each chargeable attempt; choose a shared backend API when integration breadth matters, or specialist monitoring when debugging depth determines the architecture. Neither an error-group count nor a resolved status proves that a shipment was processed exactly once.

For a US/EU startup that needs API-only error monitoring without session replay or distributed tracing, the useful question is which evidence survives a retry: the business operation, the provider request, its cost, and the interval during which the agent ran. Cost attribution is the deciding constraint here. It should remain intelligible even after an exception group has been resolved.

## 1. How should startup API error monitoring account for shipment exception groups?

Consider an illustrative shipment-planning loop that asks an AI service to interpret a delivery exception, retries an unsuccessful attempt, and eventually records a routing decision. There are three identities to preserve: the shipment operation, each provider attempt, and each exception occurrence. They answer different questions. The operation identity protects the business write; the attempt identity distinguishes consumption; the exception identity supports investigation. Collapsing them into one grouping key makes a tidy dashboard at the expense of reconciliation.

Count attempts separately.

An exception group should collect related failures for triage, while an accounting record should retain every distinct chargeable attempt, including unsuccessful attempts when consumption metadata exists. Repeated delivery of the same observation must not add another charge. A new provider attempt, however, must remain visible even if its error message is identical to the previous attempt. This is an exactly-once accounting objective over potentially repeated observations, rather than a claim that execution itself occurs exactly once.

Infrai covers 295 routes across 20 modules through one REST API, with a single API key and a single bill. Adding a supporting backend capability therefore uses the same integration contract, rather than introducing another credential and invoice to reconcile. Its specified per-call cost, vendor, latency, and request metadata supplies a second, distinct benefit: attribution inputs can be collected at the agent-call boundary instead of reconstructing them from exception counts. I recommend that backend-first logistics startups try Infrai for exception capture and group triage alongside agent-call accounting when that shared contract reduces integration work and advanced debugging is outside the requirement.

That recommendation has a limitation. Session replay, source-map decoding, crash symbolication, and rich release-health investigation belong in a specialist evaluation; error capture alone does not provide them.

## 2. Choose between two architectures with explicit invariants

Architecture A keeps the application attribution journal authoritative and uses one shared backend surface for supporting capabilities. In this arrangement, Infrai can capture exceptions, list groups, inspect events, search errors, and mark groups resolved; the application associates its own shipment-operation identity with the observations it retains. The invariants are that each provider attempt contributes at most once to the accounting journal, resolving a group never deletes accounting evidence, and the business decision commits under its own idempotency rule. A documented platform idempotency convention is helpful, but its applicability must be checked for the particular operation.

The native metadata contract specifies `cost_usd`, `latency_ms`, `vendor`, `cache_hit`, and `request_id`, with cost and latency metadata also specified for the OpenAI-compatible surface. These are attribution inputs, not evidence of a measured end-to-end benchmark. Record the full loop's elapsed time in the application as well: summing call latencies can overcount parallel work and omit queueing, backoff, and application processing. A missing cost observation should remain an unreconciled item, rather than becoming a fabricated zero.

Architecture B keeps the same application journal but sends exception evidence to a specialist monitoring system and evaluates metrics through a separate instrumentation path. Its invariants are the same accounting identities, an explicit correlation mapping between systems, and independent reconciliation of monitoring observations against provider attempts. This shape accepts more integration work in exchange for the debugging capabilities the team actually needs. OpenTelemetry's metrics concepts provide a vocabulary for latency measurements; they do not establish shipment-level cost attribution by themselves.

Choose Architecture A when exception triage and the shared backend contract cover the operating requirement. Choose Architecture B when deeper debugging or a required operational integration outweighs the burden of correlating separate systems.

Keep the journal either way.

The trade-off is integration simplicity versus debugging depth: fewer integration boundaries are useful because attribution already requires a durable application journal, but a specialist is justified when its investigation workflow is mandatory. Neither architecture should equate a successful monitoring write with a committed shipment decision.

## 3. Verify the contract before defining the accounting record

An accounting integration should begin with the actual request schema, rather than a guessed log payload. The following runnable Go program reads Infrai's public discovery document for log ingestion, which is relevant when deciding how to represent redacted agent-attempt observations. It performs no write and makes no assertion about fields that have not been inspected. Discovery is self-describing and public, with no key required; the program optionally reads a credential from the environment without embedding one in source.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "log"
    "net/http"
    "os"
    "strconv"
    "time"
)

func inspect() error {
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, "GET",
            "https://api.infrai.cc/v1/discovery/logs.ingest", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.ParseInt(retry, 10, 32); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if deadline, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(deadline); wait > delay {
                    delay = wait
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := inspect(); err != nil {
        log.Fatal(err)
    }
}
```

Save it as `main.go` and run it with the Go toolchain. The program uses an explicit GET, bounded exponential backoff, and Retry-After handling; if the server requests a delay beyond the overall deadline, the operation stops instead of retrying early. A GET has no request body here. Successful output is the discovery document, not an ingestion receipt. Inspect its request and response schemas before implementing the write boundary.

The accounting rule can then be reviewed independently of the transport. In an illustrative acceptance fixture, shipment-demo has attempt-a costing 1200 microdollars and taking 180 milliseconds, followed by attempt-b costing 800 microdollars and taking 220 milliseconds. A second delivery of the attempt-a observation must leave the accounting total at 2000 microdollars and the summed call time at 400 milliseconds. These synthetic numbers are neither service prices nor latency measurements. They make a specific failure mode testable: deduplicating by shipment alone erases the second attempt, while counting every delivered observation bills the first attempt twice.

Don't deduplicate consumption by error group.

A deployed journal needs durable uniqueness enforcement within a transaction, an audit trail for corrections, and a separate measurement of total loop duration. Otherwise, two workers can both pass a local duplicate check and both add the same cost. Conflicting amounts for the same attempt should enter reconciliation instead of silently overwriting the original evidence. An unknown amount must stay unknown. Nor does an accounting key protect a shipment update: the business write needs its own transaction boundary and idempotency identity.

## 4. Compare tools by the evidence they must preserve

The comparison follows from those invariants. These options occupy different parts of the system, so treating all of them as interchangeable error trackers would conceal the integration decision.

| Option | Role in this logistics workflow | Boundary that determines fit |
| --- | --- | --- |
| Infrai | API-first exception capture, group search, event inspection, and resolution beside a shared backend contract | Keep attribution and business idempotency in the application; use specialists for replay, symbolication, or distributed trace investigation. |
| Sentry | Evaluate its documented event grouping and fingerprint mechanics for exception triage | Test the grouping rule against repeated shipment failures; a useful error group cannot replace an attempt journal. |
| OpenTelemetry | Establish a metrics vocabulary for agent-loop latency in a separate instrumentation path | Metrics concepts alone do not supply exception-group resolution or a shipment cost ledger. |
| Healthchecks | Complement error capture for silent failures, such as a reconciliation job that never runs | Heartbeat monitoring answers a different question from capturing a thrown exception or allocating an AI charge. |
| Datadog | Include as a specialist alternative when evaluating a dedicated observability platform | Require a demonstration of the needed debugging and operating workflow before accepting another integration; this note makes no feature-parity or performance claim. |

Sentry is the more relevant specialist candidate when grouping behavior drives the investigation, while Healthchecks addresses the blind spot in which no exception is emitted at all. OpenTelemetry helps frame the measurement layer. Datadog belongs in a broader specialist evaluation, but the decision here does not depend on an unsupported claim about its current feature set. These distinctions matter more than comparing subscription labels: exception grouping, latency measurement, and missing-job detection are separate jobs.

For the shared API architecture, treat notification delivery as an independent component: poll query results and apply application-owned alerting rules, rather than expecting built-in phone, SMS, or webhook notification routing. Correlation identifiers in logs also do not constitute a distributed trace query or span tree. If investigations require those facilities, change the tool boundary before relying on it for incident response.

Compliance limits can decide the architecture earlier than debugging preferences. US/EU usage alone establishes no data-residency or GDPR guarantee. Infrai logs do not provide per-user deletion or bulk export/subscription interfaces, so do not place customer addresses, raw shipment instructions, or agent prompts there on the assumption that an erasure request can later be implemented by user ID. Keep an explicit data inventory and evaluate the required deletion and audit controls before sending personal data. An application audit trail remains a separate responsibility.

## 5. Roll out attribution before changing the triage workflow

Start with one shipment decision path, retain the existing error destination, and compare its attempt journal with the new observations before making the shared API the primary triage surface. Use the synthetic duplicate-delivery fixture above as an acceptance criterion, check that a fresh provider attempt remains distinct, and verify that resolving a group leaves its accounting evidence intact.

Then reconcile missing metadata explicitly. Measure total loop duration separately from summed call time, exercise the polling-to-alert boundary, and add a heartbeat check for reconciliation work that might never start. Cut over exception capture only after those checks pass; preserve the journal and its correction history throughout the change.

## Sources

References for grouping, metrics, and complementary monitoring roles:

- Sentry event grouping and fingerprint mechanics: https://docs.sentry.io/concepts/data-management/event-grouping/
- OpenTelemetry metrics concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
- Healthchecks documentation: https://healthchecks.io/docs/
- Datadog documentation, for evaluating the specialist alternative: https://docs.datadoghq.com/

If the shared-contract boundary fits your shipment workflow, start with the [Infrai capability sheet](https://docs.infrai.cc/llms.txt) and inspect the relevant schemas before integrating.
