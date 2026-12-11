# Support Onboarding — 3 Proof Boundaries to Move Off Registrar-Specific DNS APIs

Customer-owned zones preserve the customer's control, but they make ownership proof an external dependency of support onboarding; platform-owned zones make provisioning easier to coordinate, but a platform writing its own verification record cannot establish that a customer controls a separate domain. TL;DR: replace registrar-specific DNS APIs behind one interface while keeping 3 evidence boundaries explicit: permission to change a zone, observation of a domain challenge, and authorization to complete onboarding. Treat those as separate decisions with separate audit trails.

This is an evidence-lifecycle design for a customer support service that must prove domain ownership before onboarding completes. The migration question is therefore broader than translating record operations into a common method signature: the new interface must preserve what a verification result means when the zone owner, integration, or pending onboarding attempt changes. The implementation language of the surrounding service does not change that obligation.

Evidence needs scope.

## How should support onboarding move off registrar-specific DNS APIs?

In the proposed design, a successful write establishes only that a particular integration accepted a requested mutation. It does not satisfy the onboarding gate. The verifier must separately observe the expected challenge at the expected domain and bind that observation to the tenant and onboarding attempt that requested it. Otherwise, an integration credential with access to a platform-owned zone could accidentally become evidence for a customer-owned domain that the customer has never demonstrated control over.

Here, “ownership proof” means a bounded operational test of domain control. It is not a determination of legal ownership, the identity of a support agent, or an attestation that the account satisfies a compliance framework. Those claims require their own evidence. In a correctness-oriented backend, allowing a narrow technical signal to acquire broader meaning is an authorization defect even when every API call succeeds.

DMARC provides a useful standards boundary. RFC 7489 specifies discovery of domain policy through DNS TXT records, including the `_dmarc` naming convention, and describes the identifier alignment involved in message authentication. A support onboarding challenge should have a distinct purpose and name; observing a DMARC policy is not this design's tenant-specific ownership challenge, and satisfying the challenge is not proof that support mail will pass DMARC. The standard's policy discovery and security considerations are relevant precisely because they constrain what a DNS observation can justify.

Keep the claims separate.

For example, consider a proposed onboarding attempt for `help.customer.example`, with the customer retaining the zone and the platform managing the support account. The service would issue a challenge for that exact domain and attempt. It would not infer control from the fact that the platform can provision `tenant.support.example` in its own zone. Both names may appear in the same onboarding screen; they serve different evidentiary purposes.

## Preserve the proof contract when replacing the integration

A single DNS interface should expose the operations the service needs while preserving the distinction between requested state and observed evidence. As a design rule, record mutation belongs to a provisioning interface, challenge observation belongs to a verifier, and the final onboarding decision belongs to the application that owns tenant authorization. An adapter can implement the first boundary without being allowed to declare the last one satisfied.

That separation has a cost: more explicit state and more reconciliation work than a write-and-complete sequence. It earns its place when a migration leaves an attempt pending across an adapter change, because the application can inspect the original challenge contract instead of guessing whether an old success response still authorizes completion. Persist the tenant, exact domain, challenge identifier, expected value, expiration, and an attempt revision. These are proposed application fields, not a claim about any provider's API.

The following Go example isolates the decision rule. It deliberately receives the observation from a verifier; it is not a DNS resolver, a challenge generator, or a complete onboarding service. The example data and identifiers are illustrative.

```go
package onboarding

import (
	"errors"
	"time"
)

type Challenge struct {
	TenantID  string
	Domain    string
	ID        string
	Revision  uint64
	Expected  string
	ExpiresAt time.Time
}

type Observation struct {
	TenantID    string
	Domain      string
	ChallengeID string
	Revision    uint64
	Value       string
	ObservedAt  time.Time
}

func CheckEvidence(c Challenge, o Observation, now time.Time) error {
	if c.TenantID == "" || c.Domain == "" || c.ID == "" ||
		c.Expected == "" || c.ExpiresAt.IsZero() {
		return errors.New("incomplete challenge")
	}
	if !now.Before(c.ExpiresAt) {
		return errors.New("challenge expired")
	}
	if o.ObservedAt.IsZero() || o.ObservedAt.After(now) ||
		!o.ObservedAt.Before(c.ExpiresAt) {
		return errors.New("invalid observation time")
	}
	if o.TenantID != c.TenantID || o.Domain != c.Domain ||
		o.ChallengeID != c.ID || o.Revision != c.Revision {
		return errors.New("evidence scope mismatch")
	}
	if o.Value != c.Expected {
		return errors.New("challenge value mismatch")
	}
	return nil
}
```

The caller must load the current challenge and obtain the observation through a trusted verifier. It must also apply a deliberate freshness policy and consistent domain normalization before calling this function; the timestamp checks above only reject missing, future, or expired observations. Letting a browser submit an arbitrary observation would defeat the boundary even if all comparisons passed.

The exact-match rule is intentionally strict.

A more permissive relationship between a parent domain and a support subdomain would need an explicit authorization policy and tests of that policy. It should not emerge accidentally from a suffix comparison during an adapter rewrite.

## Make completion idempotent and reconciliation inspectable

Passing the evidence check is an input to a transaction. In this design, the transaction rechecks the current attempt revision and expiration, records the accepted evidence, and changes the onboarding state only if the attempt remains pending. A duplicate request for the same accepted attempt returns its existing outcome. A request carrying an obsolete revision cannot revive it.

This is the exactly-once mindset applied to a business transition: design for one accepted completion while allowing retries of the surrounding work. Do not make a claim that a DNS lookup or a network request happens exactly once. Keep any follow-up support provisioning behind a durable work record with its own deduplication key so that replaying delivery does not create another accepted onboarding transition.

There is a concrete trap here. If a worker reads a valid challenge, pauses, and later commits after another worker has replaced that challenge, a check performed only in memory can authorize the wrong attempt. Consider an illustrative sequence: worker A observes revision 1, the customer restarts onboarding and receives revision 2, then worker A resumes with a perfectly matching value for revision 1. Comparing that value against its own cached challenge succeeds; comparing the revision against the current database state rejects the obsolete decision. This is why the proposed revision check belongs inside the state transition, not merely in a log line before it. Expiration needs the same treatment, since evidence that was valid at observation time can expire before the application accepts completion.

Reject stale decisions.

An audit event should explain the decision: which tenant and domain were evaluated, which challenge revision was current, when the verifier observed it, and why the application accepted or rejected completion. Prefer a challenge identifier or a suitably protected evidence reference in routine logs instead of copying the raw challenge value everywhere. Retention and access rules require an organizational policy; a DNS check alone supplies no compliance retention period.

Reconciliation should compare pending attempts with their recorded evidence and committed outcomes. A retry that encounters an already completed attempt should be boring. An attempt with evidence but no committed transition should remain inspectable, so an operator can distinguish a delayed workflow from a rejected authorization decision without rerunning a mutation blindly.

## Compare zone ownership after defining the gate

The useful comparison is who can supply the evidence and what that evidence authorizes. It does not require a product ranking or an assumption that every DNS API exposes identical record semantics.

| Decision | Customer-owned zone | Platform-owned zone |
| --- | --- | --- |
| Proposed challenge workflow | Customer publishes the requested challenge, or explicitly authorizes a scoped integration | Platform provisions records within its own administrative boundary |
| Meaning of the observation | Evidence of control over the challenged domain under the defined verification policy | Evidence that platform provisioning reached the expected state |
| Completion rule | Accept only the current tenant-bound challenge | Require separate customer-domain proof when onboarding includes a customer domain |
| Operational burden | Handle an external publication step and pending attempts | Maintain internal provisioning permissions and prevent evidence from crossing tenant boundaries |

Choose customer-owned zones when retaining customer control is a requirement, accepting that onboarding must accommodate an externally completed step. Choose platform-owned zones for names the platform is meant to administer, while keeping any customer-domain verification obligation explicit. The trade-off is control versus coordination responsibility; request counts or advertised unit prices cannot decide what constitutes valid ownership evidence.

This also gives adapter evaluation a concrete scope. Require each implementation to represent the record operations actually used, distinguish an accepted request from an observed result, and expose errors without turning uncertainty into verified status. If an adapter cannot preserve a needed operation's meaning, keep that capability explicit rather than concealing it behind a universal success response. This is a proposed acceptance criterion, not an assertion about a named service.

Unknown remains pending.

## Roll out with disputed evidence still visible

Start with fixture tests for the verification contract: a matching observation, an expired challenge, a different tenant, a replaced revision, and a replay after completion. Add the concurrency case in which a challenge changes between observation and commit. These tests target the authorization decision; adapter tests should independently establish that the required record operations preserve their intended meaning.

Then introduce the replacement integration for a bounded set of pending attempts, retaining each attempt's existing proof contract unless it is explicitly invalidated and reissued. Compare verifier outcomes and audit decisions before expanding. Avoid duplicate record mutations merely to obtain comparison data; read-only comparison is enough to identify disputed evidence for review.

Measure pending-attempt age, rejection reasons, duplicate completion requests, and observation-to-decision delay. Set operational thresholds from the service's onboarding requirements rather than inventing a universal DNS waiting period. Keep the earlier integration available for a controlled rollback, but make the application’s current challenge state authoritative throughout the rollout: changing the adapter must never reset a completed transition or revive expired proof.

The migration is ready to expand when retries preserve one completion, disputed observations remain pending, and the audit trail explains which domain-control claim authorized each accepted onboarding attempt.

## References

RFC 7489 supplies the technical reference for DMARC policy discovery, identifier alignment, and the associated security considerations. The challenge lifecycle, Go boundary, and rollout criteria above are proposed application design choices; the RFC does not prescribe that onboarding protocol.

## Sources

- RFC 7489 — Domain-based Message Authentication, Reporting, and Conformance (DMARC): https://datatracker.ietf.org/doc/html/rfc7489
