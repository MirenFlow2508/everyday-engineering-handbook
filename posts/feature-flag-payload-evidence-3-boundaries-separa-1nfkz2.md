# Feature Flag Payload Evidence — 3 Boundaries Separating Malformed JSON From Invalid Writes

An AI agent using a feature flag API needs an account of malformed JSON and invalid payload rejections as well as successful writes: otherwise, a latency or cost report can describe an apparently productive loop while concealing repeated attempts to submit the same unusable document. The constraint is attribution. A rejected write must remain distinguishable from an accepted mutation, even when both belong to the same agent run.

Short answer: separate JSON parsing, payload validation, and state commitment into 3 observable boundaries; correlate their records with the agent run, and preserve a stable logical operation identifier across retries. For a Node.js caller troubleshooting malformed JSON or an invalid set, toggle, or rollout payload, inspect the actual serialized request and the endpoint contract before changing retry behavior. In the illustrative contract below, 400 identifies a decoding rejection and 422 identifies a decoded request that fails validation. Confirm that mapping against the receiving service.

Count attempts separately.

## How should a feature flag API distinguish malformed JSON from an invalid payload?

The first useful question concerns evidence, not the status code alone. Did the receiver parse the submitted bytes? Did it accept the parsed fields? Did it commit a state change? These questions define an evidence model for the developer tool that measures an agent loop, and they prevent a superficially successful transport exchange from being treated as proof that a flag changed. The proposed records are local design choices, not attributes prescribed by a tracing standard.

At the parsing boundary, record a bounded failure category and the request identifier. A malformed document cannot provide trustworthy application fields; do not depend on an operation identifier buried inside that document to correlate the rejection. Carry the logical operation identifier in request metadata under a documented local contract, and associate it with the caller's attempt record. For a Node.js client, examine the serialization boundary: an object in memory and the bytes ultimately sent are different evidence. A trailing comma in a handwritten document, for example, belongs to the parsing investigation.

At the validation boundary, identify the rejected field and rule without copying the submitted document into the error. A syntactically valid document containing a string where this endpoint requires a boolean belongs to the schema investigation, although the decoder below rejects it before the explicit validation stage. A numeric rollout outside this endpoint's declared bounds reaches that stage. Rejecting either input should produce a terminal rejection outcome for the attempt; it should not be counted as a committed flag change.

Commitment requires separate evidence.

For a backend designed with reconciliation in mind, the success criterion should be a durable mutation record containing the logical operation identifier, the resulting flag version, and the accepted operation. A trace can help locate that record, but the proposed audit trail must remain usable independently of trace retention or sampling. This is an exactly-once mindset expressed as an acceptance criterion: demonstrate one committed logical change, while retaining the distinct attempts that led to it. It is not a claim that adding a trace identifier provides exactly-once execution.

## Make the write explicit before measuring its effects

An agent instruction such as “enable this experiment” should become an explicit desired-state operation when the interface permits it. In the proposed design, setting enabled to true describes a state that can be checked during reconciliation; a relative toggle needs a more careful operation contract because applying it again can reverse the first result. A rollout also needs a declared unit. The example below chooses an integer percentage from 0 through 100, rather than leaving the caller to infer whether a fraction or a percentage was intended. These are illustrative schema decisions, not claims about an existing service.

The following Go example isolates the decoding and validation boundaries for a set operation. It rejects unknown fields and trailing JSON values, treats a missing boolean as different from false, and returns only fixed error text. It is intentionally a decoder, not an HTTP handler or a complete mutation implementation; request size limits, caller authorization, idempotency storage, and transactional commitment belong around it.

```go
package flagwrite

import (
    "encoding/json"
    "io"
)

type SetRequest struct {
    Enabled *bool `json:"enabled"`
    Rollout *int  `json:"rollout"`
}

type Rejection struct {
    Status int
    Stage  string
    Code   string
}

func DecodeSet(r io.Reader) (SetRequest, *Rejection) {
    var req SetRequest
    dec := json.NewDecoder(r)
    dec.DisallowUnknownFields()
    if err := dec.Decode(&req); err != nil {
        return req, &Rejection{400, "decode", "body_not_accepted"}
    }
    var extra json.RawMessage
    if err := dec.Decode(&extra); err != io.EOF {
        return req, &Rejection{400, "decode", "expected_one_document"}
    }
    if req.Enabled == nil {
        return req, &Rejection{422, "validate", "enabled_required"}
    }
    if req.Rollout != nil && (*req.Rollout < 0 || *req.Rollout > 100) {
        return req, &Rejection{422, "validate", "rollout_out_of_range"}
    }
    return req, nil
}
```

The decoder's 400 category deliberately includes decoding failures such as unknown fields and incompatible types; it therefore does not prove malformed JSON syntax. Preserve that distinction in the troubleshooting note. A caller seeing body_not_accepted should inspect the body against both JSON syntax and the documented schema, while rollout_out_of_range names a specific validation rule. The status is a routing hint; the bounded error code carries the actionable distinction.

This decoder also leaves duplicate-key policy unspecified. If the receiving contract requires duplicate-key rejection, add an explicit check before accepting input and include that case in contract tests. Do not present strict unknown-field handling as a complete payload-security policy.

## Correlate attempts without turning telemetry into a second ledger

Use W3C Trace Context for distributed correlation where participants support it. The specification defines traceparent and tracestate, including the trace identifier used to relate distributed work; it does not define an application idempotency key, a flag mutation receipt, or proof of authorization. Keep those responsibilities explicit. In this design, the trace links the agent run to the outbound attempt and the receiving service, while the logical operation identifier links retries to the mutation audit trail. A new attempt can have its own span without becoming a new business operation.

For latency analysis, define the measured interval before collecting it: agent-run elapsed time, outbound-attempt duration, and commitment duration answer different questions. Avoid summing a parent interval with its nested children and reporting the result as elapsed time. Likewise, describe cost as attributed usage with a declared accounting scope; if a rejected flag write follows a model invocation, rejection does not establish that the preceding invocation had no usage. Keep observed usage, any local estimate, and reconciled billing data distinguishable. No unit price is needed to diagnose this failure.

Prefer bounded stage and outcome values for aggregate metrics. Put request identifiers and logical operation identifiers in appropriately controlled detailed records, so that a dashboard can answer “how many validation rejections?” without needing a separate series for every attempt. A useful audit entry describes the authorized actor, target, accepted change, operation identifier, and resulting version; the diagnostic record needs only enough detail to explain why a rejected request never reached that entry.

Minimize retained payloads.

For a payment or ledger backend, auditability is a reason to define access and retention rules, not permission to log every prompt or request body. Trace correlation by itself does not establish compliance with any regulatory obligation. Applicable retention periods, permitted personal data, and access requirements must be established for the deployment; the tracing specification cannot settle them.

## Compare evidence strategies by the noise they introduce

After establishing the boundaries, the comparison becomes a question of what a record can prove. The table describes design trade-offs for this agent loop, rather than measured performance or product capabilities.

| Evidence strategy | Useful signal | Boundary or noise risk |
| --- | --- | --- |
| Status totals | Changes in rejected-attempt volume | Cannot establish which logical operation committed |
| Full request-body logging | Exact submitted content for permitted investigations | Retains unnecessary content unless collection is narrowly controlled |
| Correlated stage records | Parsing versus validation versus commitment | Requires a shared contract for identifiers and outcomes |
| Mutation audit trail | Durable accepted-change evidence | Does not explain every rejected attempt by itself |

The practical choice is to combine bounded stage records with a mutation audit trail, and to reserve additional payload capture for an explicitly authorized investigation. More records are useful only if they resolve an ambiguity. For example, increasing trace detail cannot repair a missing definition of whether rollout means 0–1 or 0–100; the schema must settle that question first.

## Roll out the contract with replay checks

Start with an isolated flag and a caller contract test covering malformed JSON, a missing enabled field, an out-of-range rollout, and a valid set request. Check both the rejection stage and the absence of a mutation for rejected inputs. Then replay an accepted logical operation with the same operation identifier: the intended idempotency contract should return evidence of the existing result without creating another committed change. An ambiguous timeout deserves reconciliation against that evidence before another relative operation is attempted.

Deploy the records alongside the existing measurement path, compare attempt counts with terminal outcomes, and investigate gaps before using the new data for agent-loop decisions. Accept the rollout when latency and attributed usage can be traced to distinct attempts, and every claimed flag change can be reconciled to a committed operation. That criterion keeps signal quality tied to correctness.

## References

The trace propagation standard supports distributed correlation. The endpoint schema, rejection mapping, and rollout method above are proposed design choices.

## Sources

- W3C Trace Context: https://www.w3.org/TR/trace-context/
