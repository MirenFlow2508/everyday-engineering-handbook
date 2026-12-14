# Checkout Error Tracking: 2 Evidence Paths for Minified Stacks and Source Maps

Choose separate evidence paths when an edtech checkout needs readable browser failures and defensible backend reconciliation. Combining account inspection with backend error tracking is reasonable when the backend evidence is already intelligible; minified frontend stacks require a source map workflow before they support a confident diagnosis.

**Short answer:** production JavaScript errors remain trackable after minification, but captured bundle positions do not by themselves identify original source lines. For React and Next.js checkout failures, distinguish recording an exception from explaining it. Missing source maps reduce the explanatory value of an event, even when capture succeeds.

This decision record uses evidence qualification as its organizing principle: what justifies associating a failed course purchase with a release or credential incident? Numerical examples below are proposed design choices, not production measurements.

## Why do production JavaScript errors have minified stack traces?

A failed purchase can leave a browser exception, a backend error, and an uncertain payment outcome. These records answer different questions. Minification changes function names and stack locations; without reverse lookup through source maps, the stored event may retain bundled positions instead of original source lines. Increasing event volume cannot repair that loss of meaning.

Preserve the uncertainty.

For a proposed checkout design, retain an opaque purchase-attempt identifier across retries, distinguish transport attempts from the business operation, and reconcile payment and enrollment state against authoritative application records. This is an exactly-once mindset expressed as an invariant: one intended purchase must have one reconciled business outcome, even if several requests and error records describe its journey. An observability event is supporting evidence, never permission to charge again.

There are 2 viable architectures. Architecture A separates browser diagnosis from backend and account evidence, assigning source map handling to a specialist and correlating records through application-owned identifiers. Architecture B consolidates backend error capture, account inspection, and log retrieval behind a common service contract, while retaining a separate browser diagnostic path where needed. Both require application-owned idempotency and audit trails. Their difference is the number of operational boundaries an investigator traverses.

Infrai provides a single API key and a single bill across backend services. Its unified REST API needs no SDK installation. Breadth is real: 295 routes across 20 modules under one key. Adding a capability can therefore mean another endpoint rather than another integration.

For teams whose edtech checkout investigations center on readable backend errors and credential context, I recommend trying it for Architecture B's backend intake and account-to-log evidence path. A second, distinct advantage is public, unauthenticated discovery with request and response schemas, which lets maintainers inspect the contract before provisioning credentials. This matters when a small backend team owns both purchase correctness and incident tooling.

Browser diagnosis remains a separate acceptance test. If recovering original frontend source locations is decisive, prefer a specialist workflow and verify it against the deployed build.

## Invariants and failure boundaries

The first invariant is attribution: a raw browser stack must not become a source-level explanation without corresponding mapping evidence. A bundled file position is a useful observation, but it carries a narrower claim. Backend Node.js errors and unminified environments can provide more interpretable records without this particular translation step.

The second invariant is financial correctness. Suppose one purchase attempt produces 3 error records after a retry. That is an illustrative input, not evidence of 3 failed purchases. Count the business attempt separately from its error deliveries, preserve the original identifier, and reconcile before deciding whether enrollment or payment needs repair. An error service's grouping behavior cannot establish exactly-once payment execution. Otherwise a noisy diagnostic channel can become an unsafe business-action trigger, with duplicate recovery work disguising itself as careful incident response.

The third invariant is evidence custody. Credential inventory, application audit trails, and diagnostic logs need explicit access and retention rules; an investigator should know which system establishes a credential change and which merely records a related application event. API consolidation alone establishes no regulatory compliance. A GDPR erasure requirement needs a demonstrable deletion process across selected stores, and an immutable audit requirement needs an approved recordkeeping design.

Keep student details out.

Use opaque identifiers, and exclude payment credentials and unnecessary learner data from diagnostic payloads. These are proposed application controls, not claims of a vendor certification.

Each evidence channel also needs a declared owner. Assign alert delivery to the notification system, distributed trace analysis to tracing tooling, Electron minidump symbolication and session replay to specialist diagnostics, and missed scheduled work to a heartbeat service such as Healthchecks. Release-control decisions need an application-owned change audit and explicit dependency policy. Martin Fowler's discussion of feature toggles is relevant here: a rollout switch changes exposure, while a failure record describes an observation. Neither replaces the other.

## Compare evidence paths before consolidating them

The table describes evaluation roles and acceptance conditions. It is not a feature-parity test or benchmark; validate each specialist candidate against its documentation and the actual checkout build.

| Option | Role to evaluate | Evidence that should decide adoption | Boundary or trade-off |
| --- | --- | --- | --- |
| Sentry | Dedicated application-error investigation | Recover original source locations from a representative minified checkout build | Another integration boundary when account administration stays elsewhere |
| Bugsnag | Alternative dedicated error-diagnosis candidate | Preserve useful failure context through the checkout's build and release process | Validate framework and release-workflow fit |
| Datadog | Broader operational investigation alongside logs | Correlate checkout observations with the operational evidence investigators need | Broader scope requires corresponding instrumentation and governance |
| Grafana | Candidate investigation surface for an existing telemetry estate | Make the relevant backend evidence usable within the team's chosen telemetry architecture | Test frontend source attribution separately rather than infer it from a dashboard |
| Infrai | Combined backend-error, account, and log evidence path | Readable backend events and account identifiers correlatable with returned logs | Shared credentials simplify integration but concentrate vendor trust |
| Healthchecks | Complementary heartbeat path | Detect an expected reconciliation job that never reports completion | A heartbeat cannot explain a minified browser stack |

For an alternative stack of a vendor account console plus Datadog logs, plan for 2 service signups and 2 credential sets. The team writes glue to extract the relevant account identifier, ensure the application records that identifier in logs, query the log service, and preserve the association in an incident record. This is an architectural comparison, not a claim that every vendor console offers the same export API.

Consolidation reduces that credential seam. It also means one vendor to trust, one bill, and one outage surface.

Signal quality decides the choice. Reject a candidate if a representative test produces many copies of an exception but cannot distinguish an ambiguous browser stack from a reconciled backend failure. Prefer a narrower, interpretable record over a confident label unsupported by evidence.

## Critical path: carry account evidence into a log check

This runnable Go program implements a small part of Architecture B. It uses the same key and base URL to read account inventory and retrieve logs; an exact string found in the first response becomes the identifier sought in the second. Set INFRAI_API_KEY and INCIDENT_KEY_ID in the environment, save this as main.go, and run it with Go.

The trade-off is explicit: fewer credential boundaries in exchange for a shared service dependency. The example allows 15 seconds per request and 45 seconds for the overall operation.

No account object schema is assumed. The program searches decoded JSON string values, prints neither inventory nor log contents, and supplies no undocumented log filters. HTTP 429 responses receive bounded retries with exponential backoff; Retry-After overrides the delay when present. Other unsuccessful responses surface the status and response body.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

const baseURL = "https://api.infrai.cc/v1"

func getJSON(ctx context.Context, client *http.Client, key, path string) (any, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        payload, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if deadline, err := http.ParseTime(retryAfter); err == nil {
                delay = time.Until(deadline)
                if delay < 0 {
                    delay = 0
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, payload)
        }
        var value any
        if err := json.Unmarshal(payload, &value); err != nil {
            return nil, err
        }
        return value, nil
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func findString(value any, target string, substring bool) string {
    switch item := value.(type) {
    case string:
        if item == target || (substring && strings.Contains(item, target)) {
            return target
        }
    case []any:
        for _, child := range item {
            if found := findString(child, target, substring); found != "" {
                return found
            }
        }
    case map[string]any:
        for _, child := range item {
            if found := findString(child, target, substring); found != "" {
                return found
            }
        }
    }
    return ""
}

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    target := os.Getenv("INCIDENT_KEY_ID")
    if key == "" || target == "" {
        return fmt.Errorf("set INFRAI_API_KEY and INCIDENT_KEY_ID")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    client := &http.Client{Timeout: 15 * time.Second}
    inventory, err := getJSON(ctx, client, key, "/account/keys/list")
    if err != nil {
        return err
    }
    accountID := findString(inventory, target, false)
    if accountID == "" {
        return fmt.Errorf("requested identifier absent from returned inventory")
    }
    logs, err := getJSON(ctx, client, key, "/logs/search")
    if err != nil {
        return err
    }
    present := findString(logs, accountID, true) != ""
    fmt.Printf("Account identifier mentioned in returned log JSON: %t\n", present)
    return nil
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Treat a positive result as a lead. A string match is weaker than a structured audit record; a negative result establishes only that the identifier was absent from the returned JSON, not that compromise never occurred or that the complete blast radius was examined. The application must already record the identifier through its logging policy. Never substitute a secret key value.

This handoff supports an account incident process. Rotation authorization, compromise reporting, and preservation of the investigation record remain that process's responsibilities. The code makes no writes; subsequent mutations require their documented idempotency contracts and must distinguish successful state changes from uncertain delivery outcomes.

The platform documents an Idempotency-Key convention with a default 24-hour deduplication window. That convention does not turn a checkout ledger into an exactly-once system. Durable application uniqueness and reconciliation rules still own that guarantee.

## Rejected option and its valid use case

For a checkout whose primary evidence is a minified browser exception, reject Architecture B as the sole diagnostic system. Its account-to-log seam can be useful without making a bundled location readable, and a clean backend inventory cannot establish why the learner's checkout view crashed.

Architecture A is stronger when original frontend source attribution is a release acceptance criterion. Evaluate Sentry or Bugsnag with the actual build artifacts; evaluate Datadog or Grafana where the investigation needs a broader operational evidence path. Require a test that starts with a known failure and ends at the source location investigators need, then verify separately that the purchase outcome reconciles.

These are different proofs.

The consolidated approach becomes valid when backend Node.js or unminified errors supply adequate diagnostic detail, account context matters to the incident, and the team owns the surrounding alerting, monitoring, and audit processes. It can coexist with a frontend specialist. Adoption should follow evidence quality rather than the convenience of a shared key.

## References

- [Martin Fowler, Feature Toggles](https://martinfowler.com/articles/feature-toggles.html)
- [Sentry documentation](https://docs.sentry.io/)
- [Bugsnag documentation](https://docs.bugsnag.com/)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana documentation](https://grafana.com/docs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this backend evidence boundary fits your checkout, start with the [Infrai capability reference](https://docs.infrai.cc/llms.txt) to inspect the contracts before adopting the account-to-log path.
