# Decrypt Authorized PDF Copies in Customer Workflows and Verify Resulting Artifacts

**Short answer:** decrypt only an authorized copy inside an isolated worker, verify the PDF and its expected pages, apply a traceable watermark, then release it with hashes and an audit event that supports replay.

The artifact is the product.

No shortcut.

A successful decryption alone proves very little about completeness, revision, or readability, so the workflow must make release conditional on evidence that another engineer can reconcile later; in practice, that means the worker carries the authorization reference alongside the bytes, computes a source digest before transformation, and refuses to publish until the parser, page count, watermark operation, and durable audit write have all completed in a recorded sequence that can be replayed without guessing which revision a customer actually received.

## How should a customer decrypt an authorized PDF copy and verify the document?

A password or permission grant establishes that a caller may process a copy; it does not prove that the resulting file is complete, readable, or the intended revision. PDF behavior is defined by ISO 32000-2, while encryption and permissions can vary across producers. Treat authorization as an input to a controlled state transition, not as a signal to skip inspection.

For a watermarking service, retain the source SHA-256, authorization reference, actor, request id, output SHA-256, page count, and verification timestamp. Record the watermark claim too: customer identifier, purpose, and expiry policy. Those fields make reconciliation possible when a customer sends back a copy whose filename has changed.

The bill is usually dominated by retained bytes and repeated processing, not by the hash calculation. Keep the source and final artifact according to the contractual and compliance retention schedule; discard temporary decrypted bytes as soon as verification and watermarking finish. That cuts exposure and storage, but a later dispute may require reprocessing from the authorized source. The source hash and authorization evidence therefore stay available.

## A narrow processing boundary with explicit checks

The worker accepts an authorized input, decrypts in an isolated workspace, and runs independent checks before watermarking. Keep the PDF library behind a small interface so a library upgrade cannot silently alter policy behavior.

| Stage | Evidence to record | Release condition |
| --- | --- | --- |
| Decrypt | authorization reference and source hash | decryption succeeds |
| Parse | page count and parser result | expected count matches |
| Watermark | label and output hash | watermark operation succeeds |
| Release | request id and timestamp | audit event is durable |

```go
package workflow

import (
    "context"
    "crypto/sha256"
    "encoding/hex"
    "fmt"
)

type Artifact struct {
    Bytes      []byte
    PageCount  int
    OutputHash string
}

type PDFEngine interface {
    Decrypt(ctx context.Context, encrypted []byte, secret []byte) ([]byte, error)
    PageCount(ctx context.Context, pdf []byte) (int, error)
    AddWatermark(ctx context.Context, pdf []byte, label string) ([]byte, error)
}

func Process(ctx context.Context, engine PDFEngine, encrypted, secret []byte, label string, expectedPages int) (Artifact, error) {
    plain, err := engine.Decrypt(ctx, encrypted, secret)
    if err != nil {
        return Artifact{}, fmt.Errorf("decrypt authorized copy: %w", err)
    }
    pages, err := engine.PageCount(ctx, plain)
    if err != nil || pages != expectedPages {
        return Artifact{}, fmt.Errorf("verify pages: got %d, want %d: %w", pages, expectedPages, err)
    }
    watermarked, err := engine.AddWatermark(ctx, plain, label)
    if err != nil {
        return Artifact{}, fmt.Errorf("watermark verified PDF: %w", err)
    }
    sum := sha256.Sum256(watermarked)
    return Artifact{Bytes: watermarked, PageCount: pages, OutputHash: hex.EncodeToString(sum[:])}, nil
}
```

The example returns a hash of final bytes, not a promise that every viewer renders every feature identically. Verification should include a parser-level open, page count, and policy checks for the document class. For high-risk documents, render selected pages in a second implementation and compare a stable visual or text fingerprint; this catches malformed cross-reference tables and missing resources that a shallow parse can miss.

It failed.

That short sentence belongs in an alert when a check fails, rather than a vague success metric that hides which boundary rejected the file. Keep the alert terse; keep the audit record detailed.

## Failure handling and retention choices

Make each request idempotent on an immutable tuple such as source hash, authorization reference, and watermark label. A retry that produces a second artifact must be explainable; a duplicate request should return the recorded result instead of creating an untracked copy. Emit structured events for decrypt failure, verification mismatch, watermark failure, and successful release. Never log passwords or raw document bytes.

Test the boundary with encrypted fixtures, wrong secrets, truncated files, unusual page trees, and PDFs produced by at least two independent tools. Include a fixture whose metadata changes after watermarking so the test proves which fields may drift. Rotate secrets through the surrounding key-management system, and make the authorization record addressable from the audit event without embedding sensitive content.

The trade-off is deliberate: a second renderer improves confidence but adds runtime and another dependency; parser-only checks are faster but can miss visual damage. In a regulated release path, the extra render is easier to defend during review because it supplies an independent observation, whereas a low-risk internal draft may justify parser-only verification if the retention policy and owner accept the blind spots. Choose the stronger check for documents whose release carries legal or financial consequences, and document the weaker choice when the risk is lower.

A workflow is complete when the released bytes, the decision to release them, and the evidence used to make that decision can be reconstructed. That is the exactly-once mindset applied to a file: one authorized input, one verified release record, and a clear explanation for every retry.

## Further reading

- ISO 32000-2 — Portable Document Format: https://www.iso.org/standard/75839.html
- SHA-256, NIST FIPS 180-4: https://csrc.nist.gov/pubs/fips/180-4/upd1/final
