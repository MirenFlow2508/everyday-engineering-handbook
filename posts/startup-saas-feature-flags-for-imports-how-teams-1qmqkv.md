# Startup SaaS Feature Flags for Imports (How Teams React to Missing Results)

For startup SaaS feature flags, start with basic rollout controls and a completion record for each scheduled import, including an explicit empty result when nothing needs importing. Start with a completion record for each expected run and a deadline check; use feature flags to control rollout of the importer. The bill to examine comprises retained run summaries, evaluation records, diagnostic logs, and the engineering work needed to reconstruct a decision.

TL;DR: For startup SaaS feature flags, choose the least complex evaluator that satisfies the rollout contract, and detect missing import results independently. Boolean checks and percentage rollout can cover a basic release. Approval history, experimentation, and reconstructable decisions justify evaluating a dedicated platform. Retain one durable completion summary per logical run before deciding how many individual flag evaluations to keep.

Consider a hypothetical workload: 100 accounts, 24 scheduled imports per account per day, and 20 flag checks per import. That produces 2,400 expected run summaries and 48,000 evaluation records daily if every check becomes a retained event. At equal retention horizons, evaluations dominate record count by a factor of 20. These are design inputs, not measured vendor charges; record sizes and actual billing units could change which term dominates expenditure.

## How should startup SaaS feature flags preserve import evidence?

A successful request to start work proves little about completion. For a B2B SaaS importer, the useful question is whether a scheduled interval has a terminal result attributable to the intended account, source, and logical run. An import that correctly finds zero new rows must remain distinguishable from an import that never produces a result, because confusing them either hides missing work or creates noisy alerts whenever the source is quiet.

Silence proves nothing.

The monitoring contract should name an expected interval, a deadline, and a terminal record. Record the logical run identifier, the rollout decision or configuration revision available to the worker, the outcome, and the number of committed results. Keep customer data out of this summary, although identifiers themselves still require a privacy assessment. A separate deadline checker should compare expected runs with terminal records; a Healthchecks-style tool is another candidate to assess for schedule supervision. Neither an error count of zero nor a flag evaluating to true establishes that an expected import completed.

Exactly-once is a correctness objective rather than a property bestowed by a flag service. If a retry contributes another success record, an aggregate counter may look healthy while another account's interval remains missing. Use a stable logical run key for idempotency, and specify how completion recording relates to the transaction or durable checkpoint that commits imported results.

## Move the dominant retention term without losing the decision

For the hypothetical workload, retaining the chosen flag decision once per run changes the proposed evidence volume from 48,000 evaluation records to 2,400 summaries daily. At an illustrative 30-day horizon, the comparison becomes 1,440,000 evaluation records versus 72,000 summaries. This quantifies record count, not monetary savings.

The reduction is valid only if the importer actually uses a stable decision throughout the run. If the worker reevaluates between batches, one summary cannot represent every decision unless it also records transitions. Capturing the decision at the run boundary makes consistency explicit, while an emergency stop requires a separately specified checkpoint policy whose treatment of partially committed work can be reconciled.

The runnable Go example below models a single-process deadline check with two expected runs and one completion. It prints one missing-result signal. A completed run with zero rows remains a completion. All identifiers and timestamps are synthetic.

```go
package main

import (
    "fmt"
    "time"
)

type Expected struct {
    ID       string
    Deadline time.Time
}

type Completion struct {
    RunID       string
    Rows        int
    FlagEnabled bool
    Revision    string
}

func main() {
    now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)
    expected := []Expected{
        {ID: "account-a/hour-10", Deadline: now.Add(-time.Hour)},
        {ID: "account-b/hour-10", Deadline: now.Add(-time.Hour)},
    }
    completed := make(map[string]Completion)
    record := Completion{
        RunID:       "account-a/hour-10",
        Rows:        0,
        FlagEnabled: true,
        Revision:    "import-policy-7",
    }
    if _, exists := completed[record.RunID]; !exists {
        completed[record.RunID] = record
    }
    for _, run := range expected {
        if _, exists := completed[run.ID]; !exists && !now.Before(run.Deadline) {
            fmt.Printf("missing result: %s\n", run.ID)
        }
    }
}
```

The in-memory map is not a durable audit trail and does not coordinate concurrent workers. Production implementation needs durable expectations, transactional deduplication, and alert deduplication: repeatedly detecting one overdue interval should update one incident. Pick the deadline from the import contract. A guessed timeout merely relocates noise.

## Compare the evidence obligation before selecting a platform

LaunchDarkly, PostHog, Flagsmith, Unleash, and GrowthBook belong in the evaluation. The table defines different evaluation priorities for these real alternatives; each proposed fit remains conditional on testing the actual edition and deployment. It is an acceptance-test agenda, rather than a claim that every plan provides every facility.

| Candidate | Proposed fit to evaluate | Limitation or acceptance boundary |
| --- | --- | --- |
| LaunchDarkly | A dedicated flag workflow where release governance drives selection. | Require evidence of the needed approval history, retention, and export contract before accepting the fit. |
| PostHog | A workflow where connecting release decisions to product outcomes matters. | Analytics adds little here unless someone will use it; import completion still needs independent evidence. |
| Flagsmith | A workflow prioritizing configuration and environment control. | Test account boundaries and decision reconstruction rather than accepting a basic configuration demo. |
| Unleash | A workflow where evaluation placement and deployment responsibility drive selection. | Verify update behavior under worker connectivity constraints and budget for operational ownership. |
| GrowthBook | A workflow with an explicit rollout or experiment question. | An experiment brings an analysis obligation that a basic import switch does not require. |

These are differences in selection criteria, not measured rankings. Run the same core test against every shortlisted product: change a decision, retry one logical import, and reconstruct which decision governed its committed result. Test the intended server and browser clients separately; a browser-visible decision must not become authorization for access to financial or customer data.

Infrai offers basic server-side and client-side flags through one REST API, with one API key, one bill, and no SDK required; its self-describing API provides public discovery, schemas, and runnable examples. Reading the endpoint contract gives an integration starting point, while a single key across backend capabilities reduces credential management around the importer. Its relevant fit is boolean checks and percentage rollout with polling. Assign authoritative change audit logs, evaluation statistics, parent-child dependency policy, and reversible configuration records to the surrounding system or to the requirements for a dedicated platform, and treat production deletion as a controlled operation. That division of responsibility must satisfy the team before selection.

The next runnable Go program reads a flag without assuming an undocumented response shape. Set INFRAI_API_ORIGIN to the service's HTTPS origin, INFRAI_API_KEY to the credential, and IMPORT_FLAG_KEY to an existing flag key. It prints the raw response for contract inspection, checks status codes, and retries rate limits with bounded exponential backoff while honoring Retry-After. A read does not mutate the flag. Do not log credentials or treat this diagnostic output as durable evidence.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    origin := strings.TrimRight(os.Getenv("INFRAI_API_ORIGIN"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    flag := os.Getenv("IMPORT_FLAG_KEY")
    u, err := url.Parse(origin)
    if err != nil {
        return err
    }
    if u.Scheme != "https" || u.Host == "" || u.User != nil ||
        u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
        key == "" || flag == "" {
        return fmt.Errorf("set a valid HTTPS origin, API key, and flag key")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            origin+strings.Replace("/v1/flags/is_enabled/{key}", "{key}", url.PathEscape(flag), 1), nil)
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
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if seconds > 300 {
                    return fmt.Errorf("retry deferred beyond five minutes")
                }
                wait := time.Duration(seconds) * time.Second
                if wait > delay {
                    delay = wait
                }
            } else if when, err := http.ParseTime(value); err == nil {
                wait := time.Until(when)
                if wait > 5*time.Minute {
                    return fmt.Errorf("retry deferred beyond five minutes")
                }
                if wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("request status %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

A polling contract also requires an explicit tolerance for how long workers may retain an earlier decision. Do not describe that contract as push-based realtime control. Schedule supervision belongs in the deadline checker or a dedicated monitoring tool; distributed trace investigation and client crash reconstruction need their own appropriately verified tooling. Keep those obligations visible when comparing total operating work.

For EU and US deployment requirements, ask each candidate where evaluation happens, which identifiers leave the worker, what is retained, and how export and deletion requests are handled. A region selector does not establish residency or compliance certification. Retention of reconciliation evidence and deletion of personal data can impose different obligations, so the compliance owner must approve the policy; application-controlled records and an explicitly verified deletion process matter more than a broad compliance label.

## Keep the audit claim narrower than the evidence

A request identifier, trace identifier, or error group may help connect observations, but correlation does not establish an immutable change history. OpenTelemetry's metrics concepts and Sentry's grouping documentation help distinguish aggregate observations from grouped failures. Neither should be treated as proof that a particular scheduled import produced its required result.

The deliberate retention choice here is to stop keeping every successful flag evaluation once a stable per-run decision and completion summary suffice for reconciliation. Keep diagnostic details for a separately justified investigation window. Required business evidence needs its own approved retention policy.

There is a loss.

After detailed evaluation records expire, the team cannot reconstruct every intermediate check, prove an unrecorded configuration transition, or recover the exact diagnostic sequence from a summary alone. If those details must survive an incident, retain them beforehand and include their volume in the comparison. Choose a basic evaluator for a basic rollout contract, and verify dedicated governance or analysis facilities when the evidence obligation exceeds that contract. Detect missing results from expected work and committed outcomes.

## References

The primary documentation below supports candidate evaluation and signal semantics. Verify edition-specific features and contractual retention terms before approving any product as a system of record. The arithmetic and code describe a proposed design rather than a measured deployment.

## Further reading

- OpenTelemetry metrics concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
- Sentry event grouping: https://docs.sentry.io/concepts/data-management/event-grouping/
- LaunchDarkly documentation: https://launchdarkly.com/docs/
- PostHog feature flags documentation: https://posthog.com/docs/feature-flags
- Flagsmith documentation: https://docs.flagsmith.com/
- Unleash documentation: https://docs.getunleash.io/
- GrowthBook documentation: https://docs.growthbook.io/
