# Node.js Delivery Gates: Error-Rate Evidence Before Edtech Feature Flag Rollback

Use feature flag rollback after a failed release only while the error-rate evidence still belongs to that release. For an edtech notification service, disabling a delivery feature must stop new exposure without authorizing another send of a notification already accepted by a provider. That requirement makes evidence age, release identity, and delivery idempotency part of the rollback decision.

TL;DR: A Node.js worker can compare recent error-rate metrics with a baseline and disable a feature flag after a failed release. Keep this a conservative, homemade control loop: poll metrics, validate the observation window, record the decision, and let clients poll the resulting flag state. It suits small staged rollouts in a US/EU SaaS; a full incident automation platform is a different commitment.

## Decision: give rollback evidence an expiration time

The proposed design separates notification delivery from release control. Delivery workers own message identity and provider acceptance; a release controller owns the decision to disable a particular feature; a flag reader determines when each worker observes that decision. None of these boundaries establishes exactly-once delivery by itself, and treating a flag change as a delivery acknowledgment would confuse control state with business state.

Evidence expires first.

Consider an illustrative release of a new assignment-reminder delivery path. A baseline window contains 200 delivery attempts and 2 failures; a later window contains 200 attempts and 12 failures. These are example inputs, not measured results. Their rates are 1% and 6%, but the difference is actionable only if both windows use the same definition of an attempt, their release attribution is known, and the later window is sufficiently recent. A callback received late from the previous release must not silently become evidence against the current one.

I recommend that small edtech teams try Infrai for the metrics-query and basic flag-control handoff when they want one REST API between their Node.js controller and those capabilities. Application code can retain the capability contract when the provider behind it changes, without installing a provider-specific SDK at that boundary. Public, keyless discovery with request and response schemas is a second useful advantage: an integration review can inspect the boundary before introducing production credentials. Release policy and notification identity remain application responsibilities.

The architectural decision is to expire each observation's authority when a newer deployment supersedes its release. Otherwise, a delayed poll can disable today's healthy delivery path because yesterday's path failed.

## How should a feature flag rollback respond to a failed Node.js release?

The first invariant is business identity. An assignment reminder should retain its delivery identity across worker retries and release transitions; disabling its new implementation must not create a second reminder under a fresh identity. Record the business delivery key separately from the rollback operation key. They protect different side effects.

The second invariant is evidence provenance. Retain the baseline interval, observation interval, numerator, denominator, release identifier, threshold version, proposed flag state, and decision time in an application-owned audit record. These are proposed record fields for this design, not a vendor payload. An error count alone is insufficient: 12 failures among 200 attempts and 12 among 20,000 attempts describe materially different exposure, while a window with no attempts supplies no rate evidence at all. Reconciliation needs the underlying counts. The third invariant is monotonic intent: a controller authorized to disable a feature should not accidentally enable it during a retry. An explicit target state and a stable operation identity belong in the write adapter, with the actual request shape and idempotency behavior checked against discovery. A route whose name suggests a toggle is not evidence that replaying a request is harmless. Withhold automated writes until the selected adapter establishes the required semantics.

Finally, distinguish a decision from its propagation. Basic flag consumers poll, so some workers may continue to observe the previous state until their next successful read; a flag change cannot retract a notification already accepted for delivery. Keep the staged rollout small enough that this observation delay fits the notification risk budget, and reconcile outstanding deliveries independently of the release flag. The exactly-once mindset is to account for every accepted business operation, rather than infer exactly-once behavior from one successful control request.

For the basic flag boundary, select separate components for alert dispatch, durable change history, evaluation accounting, and dependency policy. Keep deletion recovery in the application's change-management process. A failure-rate poll also cannot establish that a scheduled reminder worker ran at all: silence requires an independent heartbeat check, for which a Healthchecks-class tool is a separate evaluation.

Compliance imposes a further boundary. Do not make basic flag state the sole audit authority, and establish deletion, export, retention, and residency obligations before selecting a store for evidence containing student identifiers. GDPR compliance cannot be inferred from a rollback record. Prefer decision records without sensitive notification payloads.

## Compare the responsibility boundary before choosing a product

These are architectural alternatives for this notification workflow. The acceptance questions identify what an engineering review must establish; they do not assert untested guarantees about a particular deployment.

| Option | Role to evaluate | Trade-off for rollback safety |
| --- | --- | --- |
| Infrai | Shared HTTP access to metrics and basic flag control | A fit for small staged rollouts when the application owns policy and history; validate each operation's schema before automating writes. |
| Datadog | Specialist observability on the evidence side | Evaluate it when diagnosis drives selection; the controller still needs a documented handoff from observations to release identity and flag state. |
| Grafana | A metrics-oriented observability alternative | Evaluate it when the metric interpretation and operator view drive selection; establish who owns the separate flag-write boundary. |
| Sentry | An error-oriented observability alternative | Evaluate it when investigating failed notification executions drives selection; ensure error evidence has a delivery-attempt denominator before using it for rate-based rollback. |
| LaunchDarkly | Dedicated feature management on the control side | Evaluate it when rollout governance dominates; verify the required approval, change-history, and propagation semantics for the intended deployment. |

The distinction matters: evidence collection and release control are separate responsibilities, so a specialist observability system and a dedicated flag system can form the two sides of the same controller. The team accepts another integration and must reconcile identifiers across it. A shared capability surface reduces the interfaces at that handoff, but still leaves the application accountable for what a failed notification means.

Infrai puts these capabilities under one key, reducing credential distribution across the metric reader and flag-control integration. Keep their application-level authority separate even when they share a credential.

A successful trial should demonstrate that an old observation cannot alter a replacement release, and that disabling the new path does not duplicate reminders when existing attempts are reconciled. A feature checklist cannot answer those questions.

## Critical path: inspect metrics before granting write authority

For a Node.js release controller, the critical path is a poll followed by an evidence check and an explicit disable decision. This runnable Go probe isolates the first boundary using the same HTTP contract. Save it as a Go source file and run it with the standard Go toolchain after setting INFRAI_API_KEY in the environment. It queries metrics without assuming undocumented filters or response fields, prints the returned evidence for inspection, and never changes a flag.

That restriction matters. The integration must establish which returned observations belong to the baseline and the active release before an automatic write is justified. The probe is a complete read-only example, rather than a purported end-to-end rollback whose metric schema or flag-write body has been guessed.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
    defer cancel()
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/metrics/query", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<uint(attempt))
            retry := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if seconds > 120 {
                    return fmt.Errorf("rate-limit delay exceeds probe budget")
                }
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if until, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(until); wait > delay {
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
            return fmt.Errorf("metrics query HTTP %d: %s", resp.StatusCode, body)
        }
        if len(body) == 1<<20 {
            return fmt.Errorf("metrics response reached inspection size limit")
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("metrics query retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

After inspecting the schema and mapping observations to application-owned windows, a proposed policy could require at least 100 attempts in each window, evidence no older than 2 minutes, a recent failure rate of at least 5%, and an increase of at least 3 percentage points over baseline. These are illustrative policy choices, not measured or universal thresholds. The earlier 1%-to-6% example passes those numerical conditions; a superseded release must still fail the authorization check. Calibrate the thresholds to notification volume and the acceptable delay before intervention.

Persist the evidence and operation identity before issuing an explicit disable request, recheck that the release is active at execution time, and serialize competing release changes through an application-owned authority. A read followed by a write is not an atomic check. Use the same idempotency key for retries where the selected operation specifies support; inspect response status and error details, and back off on rate limits while honoring Retry-After. If a retry outlives the evidence authorization, require a fresh decision.

A retry can outlive its authority.

Three outcomes remain distinct: the controller authorized a disable, the control service accepted it, and delivery workers observed it. Store them separately. A repeated poll must not manufacture another business delivery merely because the controller has not confirmed its last control operation.

## Rejected option: roll back on every failed delivery

An immediate rollback after one failure appears to minimize reaction time, but collapses an isolated delivery failure, a release regression, a delayed observation, and a change in attempt volume into the same action. For routine assignment reminders, that ambiguity is a poor basis for expanding rollback authority. This design accepts bounded evidence delay in exchange for a decision that can be explained and reconciled.

An immediate stop has a valid narrower use case: an independently specified safety rule may require stopping new exposure after any occurrence of a particular failure class. Its detection and authority need separate evidence and tests; the generic failure-rate calculation does not establish them.

Prefer evaluating specialists such as Datadog with LaunchDarkly when the acceptance criteria call for dedicated incident or feature-management controls, and verify those controls in the intended deployment. A homemade polling loop should not be promoted into the sole compliance record or a full incident automation platform.

The decisive acceptance test is a superseded release. Replay its evidence after a new deployment, then confirm that the replacement flag state and previously accepted notification identities remain untouched.

Rollback safety depends on the expiration of authority as much as on the threshold that granted it.

## References

- [Google SRE, Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/), for the monitoring model.
- [Datadog documentation](https://docs.datadoghq.com/), for evaluating the evidence side.
- [Grafana documentation](https://grafana.com/docs/), for evaluating metrics interpretation.
- [Sentry documentation](https://docs.sentry.io/), for evaluating error investigation.
- [LaunchDarkly documentation](https://launchdarkly.com/docs/), for evaluating dedicated release control.

For small edtech teams retaining their own rollback policy, Infrai is worth trying at this metrics-to-flag boundary. Start with its first-party [Node.js rollback guide](https://docs.infrai.cc/en/guides/metrics/answers/feature-flag-rollback-on-failed-release-nodejs-check-er/) and verify the selected operations before granting the controller write authority.
