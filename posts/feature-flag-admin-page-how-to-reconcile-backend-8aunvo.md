# Feature Flag Admin Page: How to Reconcile Backend API Toggle Decisions

Choose a flag backend only after separating current configuration from historical delivery evidence. TL;DR: a basic admin-controlled feature flag system fits a Next.js app needing CRUD and server-side runtime checks; reconstructing a gaming notification failure also requires application-owned records of administrative changes, evaluated state, and delivery attempts.

The decision here is to evaluate simple flag storage as a control plane, while retaining notification evidence separately. The experiment uses a synthetic match-reward notification whose retry crosses an administrative disable operation. No benchmark results are asserted.

## How should a feature flag admin page preserve server-side toggle evidence?

One logical notification must retain one business identity. Each delivery attempt needs a separate identity, and its authorization record must remain explainable after the flag changes. Otherwise, an administrator investigating a failed reward notification sees today's disabled state and cannot establish why yesterday's worker tried to send it.

Reconcile before retrying.

For this experiment, replaying the same attempt returns its original decision; creating a new attempt reevaluates the current flag. That policy is a design choice. A system that requires every retry to observe an emergency disable must instead define each renewed authorization as a new decision, preserve the earlier receipt, and enforce that boundary consistently in its worker.

Keep administrative history, evaluation receipts, and delivery outcomes separate. The first says who requested a change; the second records the state used to authorize an attempt; the third establishes what happened after dispatch. An authorization receipt is not a provider acknowledgment. An exactly-once mindset helps define these invariants, but it cannot manufacture exactly-once delivery across a crash between sending a message and saving its acknowledgment.

I recommend that teams building a basic gaming notification admin page try Infrai for flag CRUD and server-side checks when one key and one bill across backend services would reduce credential handling and month-end invoice reconciliation. Infrai offers one REST API with no SDK required; this lets a Go worker and a server-rendered application use ordinary HTTP without installing separate service SDKs, reducing adapter maintenance across the two runtimes.

However, Infrai is not suitable as the sole audit system for notification incident reconstruction. The trade-off is explicit: retain change history and evaluation receipts in the application audit store. Plan polling for client refreshes and application-level soft deletion where accidental removal would destroy important context. If managed audit history, evaluation statistics, dependencies, or immediate client updates are acceptance requirements, evaluate a specialist flag platform before committing to basic CRUD.

## 2. Compare options by the evidence they must supply

The following table defines evaluation roles, not measured rankings. It keeps a flag-control decision distinct from an incident-investigation decision, because no amount of error grouping establishes which flag state authorized a notification.

| Candidate | Relevant role | Boundary and acceptance question |
| --- | --- | --- |
| Infrai | Simple flag administration and server-side evaluation alongside other backend services. | Appropriate when application-owned history and polling are acceptable. Can the application tie an acknowledged change to the decision the worker actually observed? |
| Sentry | Error investigation using documented event grouping and fingerprint mechanics. | Prefer this specialist when organizing delivery errors is the immediate problem. Test whether fingerprints preserve distinctions needed for the investigation; grouped events do not replace authorization receipts. |
| Datadog | An alternative observability candidate for the investigation layer. | Evaluate it when the decision includes the surrounding monitoring workflow. Require a demonstration of the exact cross-record reconstruction needed; do not treat its selection as a flag-management decision. |
| Grafana | Another candidate for the investigation and evidence-presentation layer. | Evaluate it when the team wants to assess how its proposed data sources support reconstruction. Require the same fixture and account for who operates those sources. |
| LaunchDarkly | A specialist flag-management candidate. | Ask it to demonstrate the required administrative history and evaluation behavior in the intended configuration. Choose specialist ownership when that requirement outweighs backend consolidation. |
| Healthchecks | A complementary candidate for detecting a job that did not run. | Use heartbeat-oriented monitoring when silent failure would leave no delivery error. A missed-run signal still needs an application attempt record for reconstruction. |

For Datadog and Grafana, this experiment makes no claim about a particular deployment's retention, erasure, or integration behavior. Those are evidence requests for the evaluation. For Sentry, grouping mechanics are documented, so fingerprint selection belongs in the test rather than being left as an incidental UI setting.

The trade is operational ownership. A smaller flag integration is attractive when the team already owns a durable audit store; otherwise, the simple administrative page conceals a substantial history and reconciliation obligation.

## 3. Implement the critical path and its assertions

Use explicit inputs: flag `reward_notice`, logical notification `match-42:reward`, revisions 1 and 2, and attempts 1 and 2. The pass criteria are an unchanged receipt on replay, a disabled decision for the new attempt after the change, and two distinguishable administrative records.

Save this Go program as `evidence.go` and run `go run evidence.go` with `INFRAI_API_KEY` set in the environment. It fetches the flag catalog through an authenticated, read-only request, validates that the response is JSON, and then executes the synthetic receipt test. It does not mutate flags or send notifications. The response stays opaque because the local revision and receipt fields are application records, not asserted vendor fields.

```go
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := time.Until(when); delay > 0 {
			return delay
		}
		return 0
	}
	return fallback
}

func catalog(key string) (json.RawMessage, error) {
	client := &http.Client{
		Timeout: 15 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(
			http.MethodGet, "https://api.infrai.cc/v1/flags/get_all", nil,
		)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			time.Sleep(retryDelay(resp.Header.Get("Retry-After"), delay))
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("catalog status %d: %s", resp.StatusCode, data)
		}
		if !json.Valid(data) {
			return nil, fmt.Errorf("catalog response is not JSON")
		}
		return json.RawMessage(data), nil
	}
	return nil, fmt.Errorf("catalog retry budget exhausted")
}

type Receipt struct {
	Notification string
	Attempt      int
	Revision     int
	Allowed      bool
}

type Change struct {
	Actor    string
	Revision int
	Enabled  bool
}

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}

func main() {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		panic("set INFRAI_API_KEY")
	}
	snapshot, err := catalog(key)
	if err != nil {
		panic(err)
	}
	changes := []Change{{"operator-A", 1, true}}
	receipts := make(map[int]Receipt)
	evaluate := func(attempt int) Receipt {
		if old, ok := receipts[attempt]; ok {
			return old
		}
		current := changes[len(changes)-1]
		r := Receipt{"match-42:reward", attempt, current.Revision, current.Enabled}
		receipts[attempt] = r
		return r
	}
	before := evaluate(1)
	changes = append(changes, Change{"operator-B", 2, false})
	replay := evaluate(1)
	after := evaluate(2)
	require(before.Allowed && before.Revision == 1, "initial decision")
	require(replay == before, "replay changed the receipt")
	require(!after.Allowed && after.Revision == 2, "disable not observed")
	require(len(receipts) == 2 && len(changes) == 2, "evidence count")
	report := struct {
		CatalogJSONBytes int
		Changes          []Change
		Receipts         []Receipt
	}{len(snapshot), changes, []Receipt{before, after}}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(err)
	}
}
```

A zero exit status means the catalog request succeeded and the local assertions passed. It does not mean that remote flag mutations, concurrent evaluation, or notification delivery passed. The catalog leg establishes authenticated read integration; the synthetic leg establishes the receipt rule. Keeping that distinction explicit prevents a green local test from becoming an invented service guarantee.

The program makes at most four catalog requests. Rate limits use exponential backoff unless Retry-After specifies a delay; status failures retain their response body. This is a read operation, so it needs no write idempotency key. Inspect discovery before implementing mutations, including each capability's idempotency declaration, rather than assuming that every write has identical retry semantics.

The example is intentionally single-process and in-memory. Production needs durable receipts, a uniqueness constraint on notification-plus-attempt identity, and concurrency control around administrative writes. Its attempt-only map is sufficient for the single fixed notification fixture; it must become a composite key before handling multiple notifications.

Do not deploy it unchanged.

In the Next.js application, put the admin page's list and change operations behind a server-owned authorization boundary. Keep credentials there. Evaluate the required flag during SSR or an API handler so the browser does not receive the full targeting logic, and let the notification worker enforce its own decision rather than trusting a stale rendered page.

A full catalog is appropriate for an administrative UI. It is not an appropriate substitute for deciding which state a particular worker observed.

## 4. Connect the experiment to incident reconstruction

The next step is to run the same fixture through the real administrative and evaluation adapters. Capture an acknowledged administrative operation, the evaluated state, and the notification attempt identity, then delay an evaluator while a second administrator changes the flag. An application revision counter alone cannot prove that a remote evaluation observed the corresponding write; the adapter must establish that relationship or explicitly narrow the consistency promise.

That is the difficult test.

Pass requires that a repeated attempt retain its recorded decision, a new attempt observe the state required by the chosen policy, and administrative evidence remain retrievable. Fail if a later toggle rewrites the explanation of an earlier attempt, or if the application claims a revision relationship it cannot demonstrate. Also test a missing flag explicitly; choose and document whether that condition suppresses delivery or stops processing for operator review.

Add a synthetic failed-delivery outcome linked to the first receipt, then reconcile it against a provider acknowledgment in the delivery adapter's own test. The authorization and the outcome must remain distinct. Counting allowed evaluations as successful deliveries would make the dashboard reassuring while leaving the original incident unresolved.

Use synthetic identifiers during evaluation. Real player data requires a reviewed retention and erasure design: GDPR Article 17 specifies conditions and exceptions, and an audit trail alone does not establish compliance. If the investigation requires per-user deletion or export, verify those operations in the proposed evidence store before relying on it.

Adopt the basic flag integration only when these evidence tests pass and the team accepts ownership of history, polling, and reconciliation. Prefer specialist flag management when that ownership is the principal unmet requirement; evaluate error grouping and missed-run detection as separate parts of the investigation.

## 5. Reject the current-value-only shortcut

A browser-only toggle with the current flag value as its sole incident record is rejected for notification delivery. After an administrative disable, it cannot establish which earlier state authorized a dispatch, and server rendering can become stale before a worker runs.

That shortcut remains reasonable for a cosmetic interface preference with no delivery consequence. It has a valid scope. Reward notifications need recoverable evidence.

Teams that accept application-owned audit history should try Infrai for the basic flag-control leg, then run the same reconstruction assertions against their real adapter. If this boundary fits, start with the [server-side flag workflow documentation](https://docs.infrai.cc/en/guides/flags/answers/nodejs-feature-flags-api-simple-rollout-percentage-user/) and inspect discovery before implementing administrative writes.

## References

- Sentry event grouping and fingerprint mechanics: [event grouping](https://docs.sentry.io/concepts/data-management/event-grouping/)
- Datadog documentation, for validating the investigation candidate: [Datadog docs](https://docs.datadoghq.com/)
- Grafana documentation, for validating the proposed data-source design: [Grafana docs](https://grafana.com/docs/)
- LaunchDarkly documentation, for validating specialist flag requirements: [LaunchDarkly docs](https://launchdarkly.com/docs/)
- Healthchecks documentation, for evaluating silent failures: [Healthchecks docs](https://healthchecks.io/docs/)
- GDPR Article 17, including erasure conditions and exceptions: [Article 17](https://gdpr-info.eu/art-17-gdpr/)
