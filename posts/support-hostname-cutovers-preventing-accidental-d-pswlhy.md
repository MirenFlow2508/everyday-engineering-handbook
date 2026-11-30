# Support Hostname Cutovers: Preventing Accidental DNS Zone Deletion During Automation

A customer support hostname must remain recoverable while clients transition to its replacement, so the automated pipeline must prevent accidental DNS zone deletion during cleanup. That constraint changes what “cleanup complete” should mean: removing the old zone can destroy the very configuration that a rollback needs, even if the deployment that requested cleanup has finished successfully.

TL;DR: Prevent accidental DNS zone deletion in an automated pipeline by defaulting cleanup to record-level deletion and requiring an explicit, execution-time allowlist for destructive zone operations. Log intent before the call. During a support hostname cutover, preserve the old destination and the records needed to return to it until the propagation and rollback acceptance criteria have been met.

The decision axis is propagation delay versus cutover speed. A pipeline can advance quickly through its deployment steps without establishing that clients have stopped depending on the previous DNS state; treating these as equivalent is the mistake this design is intended to prevent. The engineering objective resembles a ledger transition: authorize a precisely identified change, retain evidence of its intent, and reconcile the observed result before declaring the operation complete.

## How can an automated pipeline prevent accidental DNS zone deletion during cutover?

Zone deletion is keyed by domain, removes everything underneath it, and has no useful undo. Record deletion has a narrower scope and is almost always what automated cleanup actually requires. These are different authorities, even if both operations happen to be invoked by the same deployment runner.

Keep rollback possible.

For a hypothetical migration, let `help.support.example.com` move from an old support destination to a new one under change identifier `support-cutover-042`. The names and identifier are illustrative inputs, not an incident report. An automated job retiring that hostname should identify the specific record it intends to remove; it should not reinterpret “retire this support deployment” as permission to delete the containing `support.example.com` zone. That zone may hold records outside the deployment's scope, so the cleanup boundary must be established before the request is constructed.

The propagation trade-off follows from this boundary. Waiting before retirement extends the period during which two destinations must remain operable, but accelerating retirement reduces the available rollback margin. A lower configured TTL may be part of a migration plan; it is not evidence that every relevant client has moved, and no fixed waiting interval is established here. Choose the interval from the actual record configuration and acceptance evidence rather than inventing a universal propagation deadline.

The same caution applies to mail-related records. DMARC is defined in RFC 7489; an inventory of a zone containing mail policy should therefore consider those records before authorizing destruction. A support application passing its HTTP checks does not establish that unrelated records can be discarded.

## Derive the guard from the operation's scope

The ordinary cleanup path should accept a record identity. A request for a zone operation should enter a separate authorization decision, with an exact domain allowlist supplied for the current execution and a change identifier that explains why the destructive scope is necessary. Avoid suffix matching: permission for one domain should not silently authorize another domain that happens to resemble it.

An allowlist forces a human decision when the operation matters, rather than relying exclusively on approval of code that may later execute against different inputs. Its value depends on how it is supplied. A permanent wildcard embedded in the runner would defeat that purpose; a reviewed, narrowly scoped execution artifact preserves it. Treat approval as specific to the requested operation and target, and reject ambiguous inputs before making any network call.

Idempotency belongs at this boundary too. Preserve the same operation identity across retries of the same intent, and assign a new identity when the intent changes. An exactly-once mindset means that a timeout triggers reconciliation of the previous attempt, because the absence of a response does not establish the absence of a destructive effect. A local guard cannot promise exactly-once execution across a remote service.

An audit trail needs both sides of that distinction: the intended target and authorization before execution, followed by an outcome or an explicitly unresolved state. If the pre-call audit write fails, stop the destructive operation. Auditability is a design property; it is not, by itself, proof of compliance with a particular retention rule, jurisdiction, or certification. Those requirements need their own controls and evidence.

## A small executable policy boundary

This Go program evaluates an illustrative cleanup request, reads the public discovery manifest, and emits its intent as JSON. Save it as `main.go` and run it with Go, setting `INFRAI_BASE_URL` to the deployment's native API base including its `v1` prefix and `INFRAI_API_KEY` to a credential supplied by your secret manager. The read uses an explicit method, a timeout, response-status checks, and bounded backoff for HTTP 429. It performs no DNS mutation: its purpose is to make the authorization boundary independently inspectable before integrating a destructive adapter.

```go
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type Intent struct {
	ChangeID  string `json:"change_id"`
	Operation string `json:"operation"`
	Domain    string `json:"domain"`
	RecordID  string `json:"record_id,omitempty"`
}

func authorize(i Intent, zoneAllowlist map[string]bool) error {
	if i.ChangeID == "" || i.Domain == "" {
		return fmt.Errorf("change identity and exact domain are required")
	}
	switch i.Operation {
	case "record-delete":
		if i.RecordID == "" {
			return fmt.Errorf("record deletion requires a record identity")
		}
	case "zone-delete":
		if i.RecordID != "" || !zoneAllowlist[i.Domain] {
			return fmt.Errorf("zone deletion requires an exact domain approval")
		}
	default:
		return fmt.Errorf("unsupported operation %q", i.Operation)
	}
	return nil
}

func readDiscovery() error {
	base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
	key := os.Getenv("INFRAI_API_KEY")
	if !strings.HasPrefix(base, "https://") || key == "" {
		return fmt.Errorf("HTTPS API base and API key are required")
	}
	client := &http.Client{Timeout: 15 * time.Second}
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest(http.MethodGet, base+"/discovery", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1048576))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			if value := resp.Header.Get("Retry-After"); value != "" {
				if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
					delay = time.Duration(seconds) * time.Second
				} else if deadline, err := http.ParseTime(value); err == nil {
					delay = time.Until(deadline)
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
		}
		if !json.Valid(body) {
			return fmt.Errorf("discovery returned invalid JSON")
		}
		return nil
	}
	return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
	intent := Intent{
		ChangeID:  "support-cutover-042",
		Operation: "record-delete",
		Domain:    "support.example.com",
		RecordID:  "illustrative-old-help-record",
	}
	zoneAllowlist := map[string]bool{}
	if err := authorize(intent, zoneAllowlist); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := readDiscovery(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(intent); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

Changing the operation to `zone-delete` leaves this example denied because the allowlist is empty. The record identifier is deliberately illustrative, not a provider request field. In an integration, resolve it against the intended domain before execution; the function checks authorization shape, not the existence or ownership of a DNS record.

There is another boundary worth keeping explicit. Printing JSON provides inspectable output, but does not establish durable audit storage. A production runner should require its audit sink to acknowledge the intent, then invoke the selected adapter, then reconcile and record the result. This ordering keeps a successful destructive action explainable even when the runner loses its response.

## Compare services after defining the safety contract

The useful comparison is which service fits the existing support infrastructure while allowing this execution contract to be enforced. The following are selection criteria, not claims that a provider supplies the local policy above or guarantees a propagation deadline. Validate the relevant permissions and deletion behavior in the linked documentation before choosing an adapter.

| Option | When to evaluate it | Boundary to verify before adoption |
| --- | --- | --- |
| Cloudflare DNS | The support hostname already belongs to a Cloudflare-managed deployment. | Determine how the runner can receive record-management authority while zone deletion stays outside ordinary cleanup. |
| Amazon Route 53 | The team wants DNS operation review to fit an existing AWS operational process. | Verify the effective permissions of the cleanup identity and distinguish record retirement from authorization to remove the containing zone. |
| Google Cloud DNS | The support service is operated through an existing Google Cloud change process. | Check the actual caller's deletion authority and how each destructive attempt will be associated with its approval and outcome. |

Infrai offers a single key and unified billing: one API key, one invoice, and a single REST API across 295 routes and 20 modules. For a support backend, that means fewer credentials to manage and a single bill to reconcile; plain HTTP access requires no SDK. Its public, self-describing discovery surface also exposes request and response schemas, which can help review an adapter's request shape before granting destructive authority. That administrative fit does not remove the need for the same local allowlist, audit trail, and rollback decision.

Prefer the existing provider when changing it would add another migration dependency without improving this safety contract. Consolidation is a reason to evaluate a service, not evidence of faster DNS propagation. No comparative propagation measurements are asserted here.

## Roll out by separating cutover from retirement

First, capture the exact records and previous destination needed for rollback, attach the change identifier, and establish what evidence will permit retirement. Bring up the replacement support destination before advancing the hostname change. Retain the old destination while evaluating the acceptance criteria.

Then run cleanup through the record-level path. If someone requests zone deletion, require a fresh, exact-domain allowlist decision and a durable intent record before execution; a successful support cutover alone is insufficient authorization. Reconcile an ambiguous result before retrying, and close the change only after the observed state and audit outcome agree.

Speed up the preparation. Keep retirement conditional.

## Sources

References for evaluating the DNS providers and the mail-policy inventory discussed above:

- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 Developer Guide](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)
- [RFC 7489, Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)
