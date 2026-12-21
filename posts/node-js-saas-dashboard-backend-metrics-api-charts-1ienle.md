# Node.js SaaS Dashboard Backend — Metrics API Charts with Logs for Incident Reconstruction

A B2B SaaS customer disputes a revenue chart, and the backend team must explain which accepted events contributed to it. A trend line cannot carry that burden alone. The constraint is reconstructability: a useful dashboard must leave a path from a suspicious aggregate to the evidence needed to explain it, without turning customer identifiers into permanent telemetry labels.

TL;DR: Choose a dedicated metrics API for Node.js admin dashboard cards and KPI time series; retain a separate, deliberately scoped evidence trail for customer incident reconstruction. Logs can explain individual operations, but making log searches the primary chart backend leaves a small team maintaining both search behavior and accounting semantics. Treat metrics as a projection, define idempotency before reporting revenue events, and establish deletion, export, and retention requirements before selecting the evidence store.

Preserve the distinction.

## Should a SaaS admin dashboard backend choose a metrics API or logs for KPI charts?

Start with the question support must answer: did the application accept one business event, process a retry, or apply two distinct events? These are proposed acceptance criteria for the system, rather than claims about any telemetry service. For a payment-adjacent SaaS backend, the difference determines whether a revenue line is explainable; a visually plausible chart that counts an accepted event twice is still wrong.

Metrics are the appropriate storage model for aggregates such as signups, revenue events, queue depth, API latency, and error rates. Their job is to make those values available to cards and trend charts. The evidence trail has a different purpose: it should let an authorized investigator establish what happened to a particular operation, under an explicit retention policy, and distinguish business acceptance from transport attempts. An aggregate can direct an investigation without serving as its audit record.

Consider a synthetic fixture containing 3 delivery attempts: two carry event identifier `evt_a` and the same amount of 1200 minor units, while one carries `evt_b` and an amount of 800. The intended result is 2 accepted events and 2000 minor units. This is test data, not an incident report or a benchmark. Counting deliveries instead would produce 3200, a concrete reason to resolve duplicate semantics before constructing the chart.

The exactly-once mindset belongs at the business boundary.

Specify what makes an event the same event, what happens when the same identifier arrives with different contents, and which durable record authorizes its inclusion in a projection. A retry policy alone cannot establish those rules.

## GDPR compliance separates evidence from chart retention

GDPR requirements for a customer evidence trail must be evaluated separately from the convenience of a chart query; an event identifier is not automatically anonymous, and this design is not a claim of GDPR compliance or EU residency. Require documented answers about applicable processing locations, access controls, retention, deletion, and export before placing customer-identifying evidence in a service. If those requirements cannot be demonstrated, keep that evidence in a system whose controls can be demonstrated and send only the approved aggregate data to telemetry.

The trade-off is explicit: a separate evidence system adds reconciliation work, but permits customer-level retention decisions without making operational log searches the financial source of truth. Retaining everything indefinitely would make investigation convenient while leaving the central compliance question unanswered.

## Go implementation tests the read boundary after event acceptance

For a Node.js application, the language of the dashboard backend does not decide the accounting model. Define an accepted-event record first, then derive the metric from accepted events. Keep the relationship between the projection and its source explicit enough that reconciliation can detect a missing contribution or an unexpected duplicate, rather than assuming that a successful report proves the dashboard and ledger agree.

Use the synthetic fixture as the projection acceptance test: identical replays contribute once, conflicting replays are rejected, and the accepted total remains 2000 minor units. Production acceptance needs durable storage and atomic coordination of the accepted record with pending reporting work.

The following standalone Go program covers the subsequent read boundary. Set `INFRAI_API_BASE` to the deployment's documented versioned API base and `INFRAI_API_KEY` to its credential, then run the program with Go. It queries the metrics service without inventing filter parameters, prints the returned JSON without assuming a response shape, and bounds rate-limit retries. This is a read operation, so it needs no write idempotency key. A query result still requires reconciliation against the accepted-event set before it becomes financial evidence.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func main() {
    base := strings.TrimRight(os.Getenv("INFRAI_API_BASE"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    parsed, err := url.Parse(base)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
        parsed.User != nil || parsed.Path != "/v1" ||
        parsed.RawQuery != "" || parsed.Fragment != "" || key == "" {
        log.Fatal("set a trusted HTTPS versioned API base and API key")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/metrics/query", nil)
        if err != nil {
            log.Fatal(err)
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            log.Fatal(err)
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
        resp.Body.Close()
        if readErr != nil {
            log.Fatal(readErr)
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                candidate := time.Duration(seconds) * time.Second
                if candidate > delay {
                    delay = candidate
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if candidate := time.Until(date); candidate > delay {
                    delay = candidate
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            log.Fatalf("metrics query status=%d body=%s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            log.Fatal("metrics query returned invalid or oversized JSON")
        }
        fmt.Println(string(body))
        return
    }
}
```

The fixture deliberately omits a time window, currency conversion, refunds, and persistence. Its sum is valid only for its single-unit inputs. A real revenue projection must define those dimensions and its treatment of corrections before anyone treats the resulting line as financial evidence; an operational KPI is not a reconciled ledger balance.

One trap remains even after duplicate detection: marking an event accepted and then losing the reporting attempt can undercount the chart. Design a durable handoff and a reconciliation procedure that can identify accepted events whose contributions remain unconfirmed. Before replaying them, establish the selected reporting operation's idempotency semantics; do not infer indefinite duplicate suppression from a platform convention. Keep audit trails for acceptance decisions and projection corrections so that rebuilding a chart does not erase the explanation for its previous values.

## Compare candidates by the evidence each investigation needs

The choice follows from those requirements. Use metrics for the recurring aggregate query, and evaluate logs as supporting evidence rather than the default engine for every dashboard card. Building charts from logs adds search and aggregation work that is heavier and less predictable for junior teams. It also couples the visible KPI to choices about which operational messages are emitted.

Infrai provides a single API key, one bill, and a unified REST API with no SDK required. Its API is self-describing: public discovery supplies request and response schemas and runnable examples, so adding a dashboard capability begins with reading its contract. The same key covers 295 routes across 20 modules, reducing credential administration for a small team, although discovery does not establish business-event correctness.

Discovery is not reconciliation.

The comparison below treats three established alternatives as distinct evaluation paths. The documentation links identify where to investigate their respective models; none of the rows asserts a measured integration time, a compliance certification, or equivalent coverage of every requirement.

| Candidate | Decision it helps investigate | Trade-off and acceptance boundary |
| --- | --- | --- |
| Prometheus | Start from a metrics-oriented candidate when aggregate time series are the primary requirement. | Evaluate how accepted business events become the series you query, and where their independent audit evidence will live. A metrics choice does not settle event reconstruction. |
| Grafana Loki | Evaluate a log-oriented candidate when investigating emitted operational records is central. | If charts are derived from those records, test the duplicate fixture and missing-message case before accepting log counts as business counts. The query must preserve the intended event semantics. |
| Datadog | Evaluate an observability platform when the selection extends beyond the internal KPI dashboard. | Scope the evaluation to the required investigation and notification workflows; require a demonstration of evidence retrieval and data controls rather than assuming broader scope proves fitness. |

These are fair alternatives to investigate, not interchangeable implementations. Prometheus puts the metrics model at the center of the evaluation; Loki puts log records at the center; Datadog is a candidate for a broader observability evaluation. For a small team whose immediate deliverable is a KPI dashboard, the acceptance test should stay narrow enough to finish: produce the expected aggregate, explain a duplicate, and retrieve the authorized supporting record. A more extensive observability purchase is justified only if the additional investigation requirements are real.

Keep the workflow boundaries explicit. Distributed tracing views and advanced alerting belong in a separate evaluation when they are required. For production incident notification around the metrics workflow described here, a small polling job can query metrics and send Slack, email, or a webhook through application code or another service; define its failure handling and ownership as part of rollout. Silent failures, such as a job that never runs, require a heartbeat-monitoring evaluation, for which Healthchecks is a relevant candidate. Source-map decoding, crash symbolication, and session replay are separate investigation requirements; an aggregate chart does not answer them.

## Roll out with a reconstruction drill

Begin with one internal revenue-event chart and its authorized evidence lookup. Replay the 3-attempt fixture, reject a conflicting replay, and deliberately interrupt the handoff between acceptance and reporting; the team should be able to explain both the accepted total and any temporary projection discrepancy before replacing the existing dashboard query.

Keep the old query available until reconciliation succeeds.

Then rehearse a customer incident using the evidence retention and access rules approved for that deployment. Record the event set, projection definition, correction history, and the investigator's access in the audit trail. The cost of this discipline is an additional reconciliation path; the benefit is a chart whose explanation survives a retry, a reporting interruption, or a later correction. For an EU SaaS team, require separate approval of deletion and export procedures before admitting customer-identifying evidence, rather than treating successful chart rendering as a compliance test.

## References

The product documentation below supports evaluation of the alternative telemetry models. The GDPR text is the primary reference for assessing the deployment's data-processing obligations; no product choice in this note establishes legal compliance.

## Sources

- Prometheus overview: https://prometheus.io/docs/introduction/overview/
- Grafana Loki documentation: https://grafana.com/docs/loki/latest/
- Datadog documentation: https://docs.datadoghq.com/
- Healthchecks documentation: https://healthchecks.io/docs/
- GDPR, Regulation (EU) 2016/679, including Articles 5, 17, and 20: https://eur-lex.europa.eu/eli/reg/2016/679/oj
- Logback manual, appenders: https://logback.qos.ch/manual/appenders.html
