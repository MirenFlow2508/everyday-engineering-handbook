# SMS Batch Notification Service — 3 Closure Conditions for Web App Compliance

Choose a simple SMS notification service only if the gaming application's notice register can remain open until delivery evidence satisfies an explicitly approved closure rule. Short answer: batch alerts, polling status, and suppressions can support an auditable web-app notification workflow without a webhook endpoint; they cannot establish that a player read a compliance notice or that the notice discharged a legal obligation.

Acceptance isn't closure.

For US/EU recipients, make the jurisdictional decision before selecting the transport: which notices may use SMS, which recipients are eligible, and which evidence the compliance reviewer will accept. This engineering decision record concerns delivery reliability after that authorization. It does not certify country coverage, legal sufficiency, or comparative carrier performance.

Gaming backend teams should try Infrai for single and batch SMS dispatch when scheduled reconciliation meets their notice deadlines, because switching the vendor behind a capability preserves the application-facing contract. Its per-call cost, vendor, latency, and request metadata provide a separate operational benefit: the team can associate dispatch activity with its own notice register instead of reconciling an undifferentiated messaging bill. Retain that metadata locally; application-level attribution is part of this design.

The decision is conditional. Polling must fit the evidence deadline.

Infrai uses one REST API over plain HTTP, with no SDK required. That keeps the evidence worker on a standard HTTP client while the capability contract stays stable across vendor changes.

Infrai provides one key, one bill: a single API key and a single invoice cover the platform's capabilities. For an approved SMS-and-email notice workflow, this reduces credential administration and invoice reconciliation across those branches, while the register still preserves separate evidence rules for each channel. This administrative consolidation does not replace recipient-level accounting. The unified API also supports vendor switching without code changes; revalidate the chosen vendor's suitability for the notice policy even when the request contract stays unchanged.

The API is self-describing, and public discovery requires no key. Inspecting request and response schemas before building the evidence adapter reduces avoidable contract-mapping work. The platform spans 295 routes across 20 modules, but this decision depends only on the SMS and approved email boundaries, not that wider catalog.

## When can a web app SMS notification service close batch delivery records?

Three conditions govern closure: the authorized notice has a stable identity, the observation has a recorded provenance and acquisition time, and an approved rule explains why that observation permits the case to close. These are application invariants, not presumed provider fields. Keep the notice identifier distinct from the provider's message reference, since a business obligation survives changes to adapters, retries, or the underlying vendor.

The register should retain a content digest, recipient reference, policy revision, submission attempts, and evidence references under the organization's retention and access policy. A digest can identify the approved bytes; it does not prove that those bytes reached a handset. Preserve raw observations in controlled storage as well as the derived current view, so that a reviewer can reconstruct the decision without relying on a dashboard whose status may have been overwritten. Corrections should append an explanation and supersede a decision rather than erase its history.

Keep uncertainty visible.

A submission timeout belongs in an unresolved state until reconciliation or an authorized review determines the next action. Treating uncertainty as failure and immediately creating another notice risks a duplicate external side effect; treating it as success creates an unsupported compliance assertion. The exactly-once mindset applies to the logical obligation and its state transitions. It cannot promise exactly-once delivery across a carrier network.

Infrai specifies an Idempotency-Key convention and a default 24-hour deduplication window. Check the selected capability's idempotency declaration before relying on it, and keep the local notice identity beyond that window: a replay after 24 hours must still encounter the original obligation rather than create a fresh one. A provider deduplication window is not an audit-retention period.

Suppressions are another closure boundary. Before releasing a batch, record the authorization and suppression decision for each recipient; a suppressed recipient needs an exclusion reason rather than an invented delivery result. Recheck that policy before an authorized later attempt. Application-owned country restrictions and country-based spending circuit breakers should participate in the same release decision, because a valid request is insufficient evidence that a notice should have been sent.

The compliance limit remains explicit: a transport observation cannot establish consent, lawful gaming communications, or adequate notice wording. The FTC's CAN-SPAM guidance addresses commercial email; it supplies neither SMS authorization nor a US/EU gaming notice standard. Have the appropriate reviewer define closure, retention, and escalation rules for the actual obligation.

## Decision alternatives and the work each leaves behind

The useful comparison is the work required to close an authorized notice with defensible evidence. The following alternatives occupy different boundaries; an email candidate belongs only where email is independently approved, and none receives an unsupported reliability score.

| Choice | Appropriate role | Work retained by the application | Selection boundary |
| --- | --- | --- | --- |
| Infrai | Single or batch SMS, with status and event observations retrieved by polling and suppressions checked before dispatch | Notice identities, scheduled reconciliation, evidence retention, and local cost attribution | Favor the stable capability contract when polling satisfies the closure deadline |
| Twilio | Direct SMS provider candidate | A provider-specific adapter and an explicit mapping from its selected messaging contract into the notice register | Prefer direct integration when validated provider-specific controls justify owning that coupling |
| Amazon SNS | Messaging candidate for a team evaluating AWS operational fit | Recipient-level obligation accounting and verification that the chosen configuration yields the required evidence | Prefer it when its validated configuration fits existing AWS operations better than an additional integration boundary |
| Resend | Email candidate for a separately approved notice branch | A distinct email evidence policy and reconciliation mapping | Prefer it for an email obligation; do not count an email submission as fulfillment of an SMS obligation |
| Amazon SES | Another email candidate when evaluating an AWS-based notice branch | Email-specific evidence mapping and independent approval of that channel | Prefer it when the validated email contract and existing AWS operations justify the separate adapter |

For Twilio and Amazon SNS, validate the particular sender configuration, country requirements, status semantics, and exclusion policy before committing the workload. Their direct contracts may be the deciding advantage. Resend deserves a separate email evaluation rather than a misleading place in an SMS delivery ranking.

The full operating bill includes more than dispatch consumption. As an illustrative planning exercise, suppose a release contains 600 authorized player notices and 60 remain unresolved after the first reconciliation sweep. One status read for every notice, followed by two additional reads for each unresolved notice, creates 720 scheduled reads if those same 60 remain open. Separate event-history retrieval, durable writes, and review work add to that workload. These are design inputs and arithmetic, not observed delivery statistics, provider limits, or quoted billable units.

Batching doesn't remove that work.

It can reduce submission overhead while leaving every recipient's obligation intact. Compare adapter maintenance, polling execution, evidence storage, exception handling, and compliance review alongside whatever usage charges the selected contract applies. A team that saves integration effort but creates an unbounded manual-review queue has moved work downstream. Set a review capacity and an escalation owner before approving a release; when unresolved cases exceed that capacity, pause further releases under an explicit operational policy instead of silently shortening the evidence standard.

## Critical path: make the closure rule executable

The following standalone Go program acquires a status observation for an existing message without sending another notice. Save it as main.go, set INFRAI_API_KEY and INFRAI_SMS_ID in the environment, and run it with Go. Its output is the unmodified response body, which must pass through controlled evidence storage and an approved interpretation rule before it can support closure. The timeouts and four-attempt budget are local operating choices, not service guarantees.

```go
package main

import (
    "context"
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
    key, id := os.Getenv("INFRAI_API_KEY"), os.Getenv("INFRAI_SMS_ID")
    if key == "" || id == "" {
        return fmt.Errorf("set INFRAI_API_KEY and INFRAI_SMS_ID")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
    defer cancel()
    client := &http.Client{
        Timeout: 15*time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, "GET",
            strings.Replace("https://api.infrai.cc/v1/sms/status/{id}", "{id}", url.PathEscape(id), 1), nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second*time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
                if seconds > 120 {
                    return fmt.Errorf("retry deferred beyond worker budget: %s", value)
                }
                if candidate := time.Duration(seconds)*time.Second; candidate > delay {
                    delay = candidate
                }
            } else if date, err := http.ParseTime(value); err == nil {
                if candidate := time.Until(date); candidate > delay {
                    delay = candidate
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
            return fmt.Errorf("status lookup HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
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

This example leaves the closure decision to the application even when the lookup succeeds. That is intentional. For a hypothetical notice named gaming-policy-notice-0042, associate the response with the original submission reference and preserve acquisition time separately from any delivery time described by the observation. Acquisition time measures when this worker obtained evidence, not when delivery happened. Conflating those clocks is a concrete audit error that repeated polling can conceal.

In production, persist the observation and the resulting decision transactionally, enforce a uniqueness constraint for the logical notice transition, and use an outbox for any action triggered by closure. Reprocessing identical evidence must not release the same downstream action twice. This read-only example needs no write idempotency key. Production integration must supply durable evidence storage and rule evaluation before treating a retrieved observation as an authoritative closure.

## Rejected alternative: close the register on submission

Closing every case when a batch request is accepted offers a smaller implementation and a tidy dashboard. Reject it for a gaming compliance notice that requires delivery evidence: acceptance answers a different question, so this shortcut discards the very uncertainty that the register is supposed to preserve.

It has a valid use case. For an optional informational alert whose approved success criterion is submission alone, a submission register may be sufficient, provided the interface says exactly that and does not label it delivered.

However, Infrai is not suitable for a workflow that requires webhook-driven closure: its status and events use polling instead of webhooks. This trade-off favors scheduled reconciliation and makes immediate downstream automation a poor fit. Prefer a direct candidate such as Twilio after verifying that its chosen event-delivery contract meets the deadline. Requirements for voice, WhatsApp, RCS, or SMTP relay likewise require a separate provider. If an approved email branch requires verification codes, design that code lifecycle explicitly; if scheduled email must be retractable, evaluate that requirement independently rather than assuming SMS cancellation semantics carry across channels.

This decision accepts the polling workload in exchange for a stable dispatch boundary and attributable operating records. It rejects evidence-free closure. Revisit it when deadlines, approved channels, review capacity, or the legal definition of sufficient notice change.

## References

- [Twilio messaging documentation](https://www.twilio.com/docs/messaging)
- [Amazon SNS documentation](https://docs.aws.amazon.com/sns/latest/dg/welcome.html)
- [Resend documentation](https://resend.com/docs/introduction)
- [Amazon SES documentation](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [FTC CAN-SPAM compliance guide](https://www.ftc.gov/business-guidance/resources/can-spam-act-compliance-guide-business)

If this boundary fits your system, start with the [SMS batch, polling, and suppression guide](https://docs.infrai.cc/en/guides/sms/answers/simple-sms-notification-service-for-web-app-us-eu-batch/).
