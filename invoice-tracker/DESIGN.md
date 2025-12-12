# Invoice Tracker Workflow Design

## Event Flow & State Management

### Workflow Lifecycle

```
gmail.poll.scheduled
    ↓
[GmailReaderNode] → email.received
    ↓
[GmailIntentNode] → email.not_invoice (terminate)
                  → invoice.inquiry.with_attachment
                  → invoice.inquiry.no_attachment
    ↓                     ↓
    ↓              [AnalyseAttachmentNode] → attachment.not_invoice
    ↓                     ↓                 → attachment.invoice_extracted
    ↓                     ↓
    ↓─────────────────────↓
[PaymentDetailsNode] → payment.status_retrieved
    ↓
[GmailResponseNode] → email.sent
    ↓
[CleanupHandler] (workflow complete)
```

### Event Subjects

| Event | Publisher | Subscriber(s) | Payload |
|-------|-----------|---------------|---------|
| `gmail.poll.scheduled` | Scheduler/Manual | GmailReaderNode | `{cursor?: string}` |
| `email.received` | GmailReaderNode | GmailIntentNode | `{workflow_id, email_id, from, subject, body, has_attachments}` |
| `email.not_invoice` | GmailIntentNode | CleanupHandler | `{workflow_id}` |
| `invoice.inquiry.with_attachment` | GmailIntentNode | AnalyseAttachmentNode | `{workflow_id, email_id, attachment_path}` |
| `invoice.inquiry.no_attachment` | GmailIntentNode | PaymentDetailsNode | `{workflow_id, email_id, inquiry_text}` |
| `attachment.not_invoice` | AnalyseAttachmentNode | PaymentDetailsNode | `{workflow_id}` |
| `attachment.invoice_extracted` | AnalyseAttachmentNode | PaymentDetailsNode | `{workflow_id, invoice_number, amount, vendor, due_date}` |
| `payment.status_retrieved` | PaymentDetailsNode | GmailResponseNode | `{workflow_id, status: paid|scheduled|unknown, payment_date?, amount?}` |
| `email.sent` | GmailResponseNode | CleanupHandler | `{workflow_id}` |

### KV Store Keys & Data

| Key | Purpose | Lifecycle | Example Value |
|-----|---------|-----------|---------------|
| `gmail/cursor` | Last read email ID | Persistent (survives restart) | `18d4f2a1b9c3e567` |
| `workflows/{workflow_id}/email` | Email content & metadata | Per-workflow (cleanup after email.sent) | `{id, from, to, subject, body, timestamp}` |
| `workflows/{workflow_id}/attachments` | List of attachment paths | Per-workflow | `["/tmp/invoice-123.pdf"]` |
| `workflows/{workflow_id}/invoice` | Extracted invoice data | Per-workflow | `{number, vendor, amount, due_date}` |
| `workflows/{workflow_id}/payment_status` | Payment lookup result | Per-workflow | `{status, payment_date, amount}` |
| `workflows/{workflow_id}/response_sent` | Confirmation of response | Per-workflow | `{sent_at, message_id}` |

### NATS Features Required

1. **JetStream** (NatsEventBus)
   - Guaranteed message delivery (can't lose invoice inquiries)
   - Message replay (re-process failed workflows)
   - Consumer acknowledgment (node confirms processing)
   - Message deduplication (idempotency)

2. **KV Store** (NatsKeyValueStore)
   - Gmail cursor persistence (survive restarts)
   - Workflow context storage (share state between nodes)
   - TTL for workflow keys (auto-cleanup after 24h)
   - Watch for changes (optional: monitor workflow progress)

3. **Object Store** (Future: for large attachments)
   - Store email attachments (if they exceed KV size limits ~1MB)
   - Automatic cleanup after workflow completion

---

## Node Implementations

### 1. GmailReaderNode

**Type**: `gmail-reader`

**Trigger Events**: `gmail.poll.scheduled`

**State**:
- Reads: `gmail/cursor`
- Writes: `gmail/cursor`, `workflows/{id}/email`, `workflows/{id}/attachments`

**Logic**:
```java
1. Get cursor from KV (or start from beginning if null)
2. Connect to Gmail API with OAuth
3. List emails since cursor (limit: 10)
4. For each email:
   a. Create workflow_id (email-{timestamp}-{emailId})
   b. Store email content in KV
   c. Download attachments to /tmp/{workflow_id}/
   d. Store attachment paths in KV
   e. Publish email.received event
   f. Update cursor to this email ID
5. Persist cursor in KV
```

**Configuration**:
```json
{
  "oauth_client_id": "...",
  "oauth_client_secret": "...",
  "oauth_refresh_token": "...",
  "poll_interval_seconds": 60
}
```

---

### 2. GmailIntentNode

**Type**: `gmail-intent`

**Trigger Events**: `email.received`

**State**:
- Reads: `workflows/{id}/email`

**Logic**:
```java
1. Get email content from KV
2. Use LangChain4j to call OpenAI with prompt:
   "Is this email asking about an invoice or payment status?
    Email: {subject} / {body}"
3. If NOT invoice inquiry:
   → Publish email.not_invoice
4. If IS invoice inquiry:
   a. Check has_attachments flag
   b. If attachments exist:
      → Publish invoice.inquiry.with_attachment
   c. If no attachments:
      → Publish invoice.inquiry.no_attachment
```

**Dependencies**:
- LangChain4j + OpenAI integration
- Prompt template for intent classification

---

### 3. AnalyseAttachmentNode

**Type**: `analyse-attachment`

**Trigger Events**: `invoice.inquiry.with_attachment`

**State**:
- Reads: `workflows/{id}/attachments`
- Writes: `workflows/{id}/invoice`

**Logic**:
```java
1. Get attachment paths from KV
2. For first PDF/image attachment:
   a. Use LangChain4j + OpenAI Vision/OCR to extract text
   b. Use LangChain4j Agent to parse invoice fields:
      - Invoice number
      - Vendor name
      - Amount
      - Due date
3. If successfully extracted:
   a. Store invoice data in KV
   b. Publish attachment.invoice_extracted
4. If not an invoice:
   → Publish attachment.not_invoice
```

**Dependencies**:
- LangChain4j + OpenAI Vision API
- PDF/Image reading libraries

---

### 4. PaymentDetailsNode

**Type**: `payment-details`

**Trigger Events**:
- `invoice.inquiry.no_attachment`
- `attachment.not_invoice`
- `attachment.invoice_extracted`

**State**:
- Reads: `workflows/{id}/email`, `workflows/{id}/invoice` (optional)
- Writes: `workflows/{id}/payment_status`

**Logic**:
```java
1. Get invoice data from KV (if available)
2. If invoice number exists:
   a. Query payment API: GET /payments/{invoice_number}
3. If no invoice number:
   a. Use email content to guess/search
   b. Or use LLM to extract invoice ref from email body
4. Store payment status in KV:
   - PAID: {status: "paid", payment_date: "2024-01-15"}
   - SCHEDULED: {status: "scheduled", payment_date: "2024-02-01"}
   - NOT_FOUND: {status: "unknown", message: "Not found in system"}
5. Publish payment.status_retrieved
```

**Configuration**:
```json
{
  "payment_api_url": "http://localhost:8080/api",
  "payment_api_token": "..."
}
```

---

### 5. GmailResponseNode

**Type**: `gmail-response`

**Trigger Events**: `payment.status_retrieved`

**State**:
- Reads: `workflows/{id}/email`, `workflows/{id}/payment_status`
- Writes: `workflows/{id}/response_sent`

**Logic**:
```java
1. Get original email from KV
2. Get payment status from KV
3. Use LangChain4j to generate response:
   - If PAID: "Your invoice #{number} was paid on {date}"
   - If SCHEDULED: "Your payment is scheduled for {date}"
   - If UNKNOWN: "We couldn't find this invoice. A team member will contact you."
4. Send email via Gmail API (reply to original)
5. Store response confirmation in KV
6. Publish email.sent
```

---

## Manual Intervention Support

Allow ops team to reprocess specific emails:

```bash
# Publish manual event to read specific email
nats pub gmail.poll.scheduled '{"cursor": "18d4f2a1b9c3e567"}'
```

This will:
1. Move cursor to that email
2. Reprocess it through the workflow
3. Useful for debugging or recovering from failures

---

## Cleanup & Error Handling

### Automatic Cleanup
- Set TTL on workflow keys: 24 hours
- Delete temp files after `email.sent`

### Error Recovery
- Each node should be idempotent (handle duplicate events)
- Use JetStream consumer groups (only one instance processes each message)
- Dead letter queue for persistent failures (after 3 retries)

### Monitoring
- Track workflow progress in KV: `workflows/{id}/status`
- Expose metrics: emails_processed, invoices_extracted, payments_found
