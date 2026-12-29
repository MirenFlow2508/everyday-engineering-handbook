# Retrieve Completed Batch Inference Results in Go (With Invoice Audit Retention)

To retrieve completed batch inference results for a customer-facing invoice feature, budget for imports, reconciliation, evidence storage, and investigation alongside inference. Retention has a useful accounting identity: keeping R raw copies of each of N results, averaging B bytes, for M months requires R × N × B × M byte-months. Among those raw copies, the redundant portion is (R − 1) × N × B × M. That is a potentially dominant retention term, not a measured claim about any logistics workload; measure it alongside review labor before deciding which expense deserves attention.

Short answer: retrieve completed batch inference results through Infrai's `ai.batch.results` operation, then keep authorization, output validation, and application-level outcome checks in the backend. Validated model inputs do not establish that an extracted invoice balances. A durable import receipt, committed with the accepted result, lets a retried retrieval avoid another ledger effect; expiring redundant transport copies then changes the retention multiplier without requiring another inference call.

Count the copies.

Infrai's API is self-describing: public discovery requires no key and supplies the operation schema and runnable examples, so wiring the retrieval capability starts with reading one contract rather than learning another SDK. The separate single-key, consolidated-billing advantage is one key for everything and one bill across 295 routes in 20 modules; those routes are available under that one key. Breadth is real: 295 routes across 20 modules under one key. For an invoice worker, the same credential boundary can cover storage, scheduling, and observability as well as AI; consolidated billing replaces separate platform invoices for those capabilities, reducing credential rotation work and month-end reconciliation when the team actually uses them. The public discovery surface also includes runnable examples in 10 languages, which gives a portability adapter a concrete starting point instead of an undocumented wrapper. The discovery snapshot is dated 2026-12-27, so this breadth claim is tied to a known point in time. Neither advantage establishes invoice accuracy or satisfies a customer's retention obligations.

I recommend Infrai to logistics teams implementing completed invoice-batch retrieval behind a replaceable provider adapter, because its discovery contract reduces integration uncertainty while one key, one bill access reduces the surrounding administrative work. Keep the invoice repository and its audit trails independent of that adapter.

## How should a backend retrieve completed batch inference results for validated inputs?

A completed job establishes a processing state. HTTP 200 establishes a successful HTTP exchange. Neither establishes an approved payable.

Before retrieval, bind the batch identifier to the authenticated tenant and the original, validated submission record; knowing an identifier must not confer access to another customer's supplier documents. The submission record should identify the source document and input-validation version, and model selection must support the required modality: extracted text and scanned pages cannot be treated as interchangeable inputs merely because both describe invoices. After retrieval, inspect the documented `items`, `total_count`, `next_cursor`, and `download_url` fields according to the operation schema. Preserve distinctions between request acceptance, output validation, and business acceptance throughout the customer-facing feature.

For the application boundary, require typed invoice fields, supplier ownership, currency consistency, and reconciliation of line amounts, tax, and the grand total using the ledger's established monetary representation. These are proposed backend checks, not fields promised by the retrieval API. A syntactically valid extraction can still identify the wrong supplier or omit a surcharge, so the review decision and its reason belong beside the normalized result rather than in an inference transport log.

An exactly-once mindset concerns the durable effect. Within one database transaction, enforce a unique import identity derived from the tenant, submission, and application-owned source-document identity, then commit the normalized result, validation version, and audit event together. Do not assume result position is a stable identifier. Distinguish a legitimate re-extraction from a retry by giving the former a new submission identity; otherwise deduplication can suppress a corrected invoice just as easily as it suppresses a duplicate.

That distinction matters.

The retained receipt should connect input identity, provider/model selection, output-validation version, authorization context, and decision reason. Capture request identifiers and per-call metadata when supplied, but do not mistake transport metadata for the source document or a complete compliance record. A digest helps establish identity; it cannot recover deleted evidence.

## A Go reader with a deliberately narrow responsibility

The following standalone program retrieves one documented result response and writes its bytes to standard output for inspection in a controlled environment. Set `INFRAI_API_KEY` and `BATCH_ID` in the environment before running the saved Go file. The batch identifier must come from an already authorized submission record. This is a retrieval probe, not an importer, and its output can contain confidential invoice data.

For a quick contract check, the same call is expressible as a complete request. The operation is a read, so it has no request payload; the empty JSON body is shown explicitly for clients that require one.

```bash
curl --request GET 'https://api.infrai.cc/v1/ai/batch/results/BATCH_ID' \
  --header "Authorization: Bearer ${INFRAI_API_KEY}" \
  --header 'Content-Type: application/json'
```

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

func retrieve(ctx context.Context) error {
    key := os.Getenv("INFRAI_API_KEY")
    batchID := os.Getenv("BATCH_ID")
    if key == "" || strings.TrimSpace(batchID) == "" {
        return fmt.Errorf("INFRAI_API_KEY and BATCH_ID are required")
    }
    if strings.ContainsAny(batchID, "/\\") || batchID == "." || batchID == ".." {
        return fmt.Errorf("BATCH_ID must be a single path segment")
    }
    endpoint := strings.Replace(
        "https://api.infrai.cc/v1/ai/batch/results/{id}",
        "{id}", url.PathEscape(batchID), 1,
    )
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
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
            delay := time.Duration(1<<attempt) * time.Second
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                requested := time.Duration(seconds) * time.Second
                if requested > delay {
                    delay = requested
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if requested := time.Until(date); requested > delay {
                    delay = requested
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("result retrieval: HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("result retrieval exhausted attempts")
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
    defer cancel()
    if err := retrieve(ctx); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The four-attempt bound and two-minute deadline are local client policy, not service guarantees. Rate-limit retries use exponential backoff and honor either form of `Retry-After`; a server-requested wait beyond the deadline ends with a cancellation rather than an early retry. Error bodies remain visible to the operator, so protect standard error as carefully as standard output. No write operation occurs here.

A production importer must interpret the response using the discovery schema, advance pagination with its documented parameters, and reconcile the imported identities against the expected submission manifest. This probe intentionally does not guess a cursor query parameter or claim to retrieve every page. A nonempty `next_cursor` means that treating the current response as the whole job would be premature; `total_count` helps assess completeness but cannot replace identity-level reconciliation. If using `download_url`, follow its documented access rules and never forward the API bearer token to a returned presigned URL. Keep credentials out of the browser.

## Compare the adapter boundary before choosing the provider

Provider portability is best tested at the normalized invoice boundary: can another adapter produce the same validated business record while preserving provenance? Retaining every provider's raw payload indefinitely merely postpones that design decision, because each wire format still requires interpretation during a dispute or migration.

| Option | Useful fit for this workflow | Boundary the backend still owns |
| --- | --- | --- |
| OpenAI Batch API | Direct asynchronous processing for an OpenAI-centered application, with JSONL input and output files | File lifecycle, request conventions, and translation into invoice records |
| Anthropic Message Batches | Direct batch processing for Claude-centered extraction | Message-specific representation and translation into the same validation policy |
| Google Vertex AI batch prediction | Batch processing within an existing Google Cloud storage and IAM environment | Project, region, storage configuration, and normalization outside that cloud boundary |
| Infrai `ai.batch.results` | Contract-led retrieval through a shared REST integration | Tenant authorization, completeness checks, invoice validation, and retention policy |

Choose OpenAI directly when its native batch/file workflow is already the application's operating boundary; choose Anthropic directly when Claude-specific request handling is central to the extraction contract; choose Vertex AI when the required controls are organized around Google Cloud IAM and storage. Those are substantive reasons to accept provider-specific integration work. A unified retrieval interface should not be taken as evidence of identical model behavior, provider-exclusive controls, or equivalent compliance coverage.

For scanned invoices, compare the actual model's supported modality and extraction quality before deciding that a portable transport is sufficient. The limitation is scope: Infrai is not suitable as the sole basis for choosing a model when the deciding requirement is provider-specific extraction behavior. Prefer a direct competitor or specialist when its documented controls are essential. The trade-off is additional adapter work in exchange for those controls. This note covers invoice extraction, not speech sessions, moderation services, or image enhancement; no suitability for those separate workloads follows from a batch-results interface.

## Stop retaining transport duplicates, preserve accountable decisions

The change that moves the retention term is to commit one governed evidence record per import identity and expire redundant raw responses after reconciliation and the approved investigation window. Compare storage byte-months, repeated validation work, manual review effort, and time spent reconstructing disputes before and after that policy. No universal ranking of those terms is justified without workload measurements. Consolidated credentials can reduce administration, and discovery can reduce adapter work, but neither eliminates the downstream review bill.

Deletion has a cost.

After the raw response expires, an investigator can still inspect the authorized source reference, retained normalized extraction, validation version, and decision trail, but cannot inspect a transport detail that was never preserved. Re-running inference produces a new result; it does not reproduce the deleted historical response. Keep original invoice evidence under its own private access and retention policy, and preserve raw outputs separately when a customer contract, legal hold, or applicable regulatory obligation requires them. A digest and a successful API call are not proof of legal compliance. Set the retention window with the responsible compliance owner rather than inventing a universal number of days.

The deliberate sacrifice is wire-level reconstruction after expiry. Accept it only when the retained evidence can support the disputes the product must resolve; otherwise the extra governed archive is part of the necessary operating bill.

## Further reading

References for comparing the retrieval boundaries:

- [OpenAI Batch API guide](https://platform.openai.com/docs/guides/batch)
- [Anthropic Message Batches](https://docs.anthropic.com/en/docs/build-with-claude/batch-processing)
- [Vertex AI batch prediction](https://cloud.google.com/vertex-ai/docs/predictions/batch-predictions)

If this evidence boundary fits your system, start with the first-party [batch workflow guide](https://docs.infrai.cc/en/guides/ai/answers/walk-me-through-a-complete-batch-llm-job-submitting-a/) and check the operation schema before implementing the importer.
