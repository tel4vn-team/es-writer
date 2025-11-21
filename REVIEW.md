# Code Review - ES-Writer

**Date:** 2025-11-21
**Reviewer:** Claude Code
**Repository:** es-writer

---

## Executive Summary

This review identifies critical bugs, security vulnerabilities, and architectural improvements needed for the ES-Writer service. The most critical issue is **data loss risk** due to improper write confirmation logic that acknowledges RabbitMQ messages even when Elasticsearch writes fail.

**Severity Breakdown:**
- 🔴 Critical: 4 issues (data loss, security vulnerabilities)
- 🟠 High: 8 issues (outdated dependencies, error handling)
- 🟡 Medium: 9 issues (code quality, maintainability)
- 🟢 Low: 1 issue (documentation)

---

## 🔴 CRITICAL ISSUES

### 1. Data Loss Bug - Messages ACKed Despite Elasticsearch Failures

**Location:** `app.go:68-149`, `input-rabbitmq.go:51-92`

---

#### 📊 COMPLETE FLOW ANALYSIS: RabbitMQ → Elasticsearch → Confirmation

Let me trace the **exact flow** of how messages are currently processed and confirmed:

---

##### **STEP 1: Message Received from RabbitMQ**

**File:** `input-rabbitmq.go:51-84`

```go
func (this *RabbitMqInput) onMessage(ctx context.Context, m amqp.Delivery, handler PushCallback) {
    // Line 52-55: Validate delivery tag
    if m.DeliveryTag == 0 {
        this.ch.Nack(m.DeliveryTag, false, false)
        return
    }

    // Line 72: Call push handler (returns: error, ack, buffer)
    err, ack, buffer := handler(ctx, m.Body)

    // Line 73-75: Log error but continue processing
    if err != nil {
        logrus.WithError(err).Errorln("Failed to handle new message: " + string(m.Body))
    }

    // Line 77-79: ACK immediately if handler says to
    if ack {
        this.ch.Ack(m.DeliveryTag, false)  // ✅ ACKed immediately
    }

    // Line 81-83: OR store deliveryTag for later batch ACK
    if buffer {
        this.tags = append(this.tags, m.DeliveryTag)  // 📦 Stored for flush
    }
}
```

**Key Point:** The message is either:
- ACKed immediately (line 78) if `ack=true`
- Stored for batch ACK (line 82) if `buffer=true`

---

##### **STEP 2: Message Processing Logic**

**File:** `app.go:68-116`

```go
func (this *App) push() PushCallback {
    return func(ctx context.Context, body []byte) (error, bool, bool) {
        buffer := false
        ack := false

        // Line 72-75: Parse message
        element, err := action.NewElement(body)
        if err != nil {
            return err, ack, buffer  // ❌ Returns ack=false, buffer=false
                                     // Message NOT ACKed, will be redelivered
        }

        // Line 77-89: Message filtering
        if "" != this.urlContains {
            if !strings.Contains(element.Uri, this.urlContains) {
                return nil, true, false  // ✅ ACKed immediately (filtered out)
            }
        }

        // Line 91-102: Handle unbulkable requests (indices create/delete)
        requestType := element.RequestType()
        if "bulkable" != requestType {
            if this.buffer.Length() > 0 {
                this.flush(ctx)  // ⚠️ Flush buffer first
            }

            err = this.handleUnbulkableRequest(ctx, requestType, element)
            ack = err == nil  // ✅ ACK only if ES operation succeeded

            return err, ack, buffer
        }

        // Line 104: Add to buffer (bulkable operations)
        this.buffer.Add(element)

        // Line 106-110: Check if buffer is full
        if this.buffer.Length() < this.count {
            buffer = true  // 📦 Tell RabbitMQ to store deliveryTag
            return nil, ack, buffer  // ack=false, buffer=true
        }

        // Line 112: Buffer is full, flush to ES
        this.flush(ctx)  // 🚨 CRITICAL: This is where the bug is!

        return nil, ack, buffer  // Returns ack=false, buffer=false
                                 // But messages already ACKed in flush!
    }
}
```

**Key Point:**
- For **unbulkable** requests (line 99): ACK is conditional on ES success ✅
- For **bulkable** requests (line 104-112): Messages go to buffer and get flushed 🚨

---

##### **STEP 3: Flush Buffer to Elasticsearch**

**File:** `app.go:140-150`

```go
func (this *App) flush(ctx context.Context) {
    // Line 141: Create ES bulk service
    bulk := this.es.Bulk().Refresh(this.refresh)

    // Line 143-145: Add all buffered elements to bulk request
    for _, element := range this.buffer.Elements() {
        bulk.Add(element)
    }

    // Line 147: Execute bulk request to ES
    this.doFlush(ctx, bulk)  // ⚠️ May have partial failures!

    // Line 148: 🚨 BUG: Clear buffer WITHOUT checking results
    this.buffer.Clear()

    // Line 149: 🚨 BUG: ACK all messages WITHOUT checking results
    this.rabbit.onFlush()
}
```

**🚨 CRITICAL BUG:**
- Line 148-149 execute **REGARDLESS** of ES response
- No checking if individual items succeeded or failed
- All messages are ACKed unconditionally

---

##### **STEP 4: Execute Bulk Request to Elasticsearch**

**File:** `app.go:152-183`

```go
func (this *App) doFlush(ctx context.Context, bulk *elastic.BulkService) {
    var hasError error
    var retriableError bool

    // Line 156-175: Retry loop
    for _, retry := range retriesInterval {
        // Line 157: 📤 ACTUAL ES WRITE HAPPENS HERE
        res, err := bulk.Do(ctx)

        // Line 159-170: Handle connection-level errors
        if err != nil {
            hasError = err
            if this.isErrorRetriable(err) {
                retriableError = true
                time.Sleep(retry)
                continue  // Retry
            } else {
                retriableError = false
                break  // Give up
            }
        }

        // Line 172: ⚠️ Check individual item results
        this.verboseResponse(res)  // Only logs, doesn't return failures!

        break  // Success
    }

    // Line 177-182: Only panics on total failure
    if hasError != nil {
        logrus.Panicln("failed flushing")  // Crashes entire app
    }
    // ❌ NO return value indicating partial failures!
}
```

**Key Point:**
- Line 157: Bulk write to ES happens here
- Line 172: Item-level errors are checked but **NOT returned**
- Line 177-182: Only **total failures** cause panic
- **Partial failures are ignored**

---

##### **STEP 5: Check Bulk Response (But Do Nothing)**

**File:** `app.go:203-218`

```go
func (this *App) verboseResponse(res *elastic.BulkResponse) {
    // Line 204-215: Iterate through response items
    for _, rItem := range res.Items {
        for riKey, riValue := range rItem {
            // Line 206-213: Check if item failed
            if riValue.Error != nil {
                // ❌ ONLY LOGS - DOES NOT TRACK OR RETURN FAILURE
                logrus.
                    WithField("key", riKey).
                    WithField("type", riValue.Error.Type).
                    WithField("phase", riValue.Error.Phase).
                    WithField("reason", riValue.Error.Reason).
                    Errorf("failed to process item %s", riKey)
            }
        }
    }

    // Line 217: Log success duration
    logrus.Debugln("[push] bulk took: ", res.Took)
}
```

**🚨 CRITICAL BUG:**
- Individual item failures are **LOGGED but IGNORED**
- No return value to indicate which items failed
- Caller (`doFlush`) has no way to know about partial failures

---

##### **STEP 6: ACK All Messages (Even Failed Ones)**

**File:** `input-rabbitmq.go:86-92`

```go
func (this *RabbitMqInput) onFlush() {
    // Line 87-89: ACK ALL stored delivery tags
    for _, deliveryTag := range this.tags {
        this.ch.Ack(deliveryTag, true)  // 🚨 ACKs EVERYTHING
    }

    // Line 91: Clear the tags array
    this.tags = this.tags[:0]
}
```

**🚨 CRITICAL BUG:**
- Called from `app.go:149` after `buffer.Clear()`
- ACKs **ALL** messages in the batch
- No way to know which messages actually succeeded in ES
- **Failed messages are ACKed and lost forever**

---

#### 🔥 THE COMPLETE BUG SCENARIO

**Example: Batch of 50 messages**

```
1. 50 messages received from RabbitMQ
   └─> deliveryTags stored: [1,2,3,...,50]

2. Buffer fills up, flush() called
   └─> Bulk request created with 50 operations

3. Sent to Elasticsearch
   └─> ES responds:
       ✅ 45 operations succeeded
       ❌ 5 operations failed (e.g., validation error, mapping conflict)

4. verboseResponse() called
   └─> Logs 5 errors
   └─> Returns void (no indication of failures)

5. buffer.Clear() executes
   └─> All 50 elements cleared from buffer

6. rabbit.onFlush() executes
   └─> ALL 50 messages ACKed: ch.Ack(1), ch.Ack(2), ..., ch.Ack(50)

7. Result:
   ✅ 45 messages in Elasticsearch
   ❌ 5 messages LOST FOREVER (ACKed but never written)
```

---

#### 💥 Impact Analysis

**Scenario 1: Mapping Conflict**
- Producer sends document with wrong field type
- ES rejects: `"type": "mapper_parsing_exception"`
- Current behavior: Message ACKed, data lost
- Expected behavior: Message NACKed, requeued or sent to DLQ

**Scenario 2: Version Conflict**
- Concurrent updates to same document
- ES rejects: `"type": "version_conflict_engine_exception"`
- Current behavior: Message ACKed, update lost
- Expected behavior: Message requeued for retry

**Scenario 3: Index Doesn't Exist**
- Index deleted while message in buffer
- ES rejects: `"type": "index_not_found_exception"`
- Current behavior: Message ACKed, data lost
- Expected behavior: Message NACKed, trigger alert

**Real-World Impact:**
- **Silent data loss** - no way to detect missing documents
- **Inconsistent state** - producers think message was processed
- **Audit failures** - cannot trace lost messages
- **Data integrity violation** - breaks exactly-once semantics

**Required Fix:**
1. Track delivery tags per bulk item
2. Parse bulk response for each item
3. Only ACK successfully written items
4. NACK or requeue failed items
5. Implement dead-letter queue for permanent failures

**Estimated Effort:** 2-3 days

---

### 2. Hardcoded Production Credentials

**Location:** `.env.sample:9,14`

**Problem:**
```yaml
RABBITMQ_URL=amqp://tel4vn:tel4vn2020@rabbitmq:5672/
ES_PASSWORD=tel4vnEs2021
```

These appear to be real production credentials, not placeholders.

**Impact:**
- Credentials exposed in public repository
- Unauthorized access to RabbitMQ and Elasticsearch
- Compliance violations (GDPR, SOC2, etc.)

**Required Action:**
1. **IMMEDIATE:** Rotate these credentials if they're production
2. Replace with placeholder values: `CHANGEME`, `your-password-here`
3. Audit access logs for unauthorized usage
4. Implement secrets management (HashiCorp Vault, AWS Secrets Manager)

**Estimated Effort:** 1 hour + rotation time

---

### 3. Passwords Logged in Debug Mode

**Location:** `cmd/main.go:33`

**Problem:**
```go
if *ctn.Debug {
    logrus.Infof("ElasticSearch Password: %s", *ctn.EsPassword)  // ❌
}
```

**Impact:**
- Credentials leaked to log files
- Accessible to anyone with log access
- Compliance violations

**Required Fix:**
```go
logrus.Infof("ElasticSearch Password: [REDACTED]")
```

**Estimated Effort:** 10 minutes

---

### 4. Missing .env in .gitignore

**Location:** `.gitignore:1-2`

**Problem:**
```
vendor/
.idea/
```

Missing `.env` means developers might commit credentials.

**Required Fix:**
Add to `.gitignore`:
```
.env
*.env.local
.env.*.local
```

**Estimated Effort:** 5 minutes

---

## 🟠 HIGH PRIORITY ISSUES

### 5. Outdated Go Version (Security Risk)

**Location:** `go.mod:3`, `Dockerfile:1`

**Problem:**
- Using Go 1.15 (released August 2020)
- Go 1.15 reached EOL February 2022
- No security patches for 3+ years

**Impact:**
- Known security vulnerabilities
- Missing performance improvements
- Compatibility issues with modern tools

**Required Fix:**
Update to Go 1.21+ (current stable: 1.21)

**Estimated Effort:** 1-2 days (includes dependency testing)

---

### 6. Deprecated Elasticsearch Library (EOL)

**Location:** `go.mod:16`

**Problem:**
- Using `gopkg.in/olivere/elastic.v5` (Elasticsearch 5.x)
- Elasticsearch 5.x EOL: March 2019 (6+ years ago)
- No security updates since 2019

**Impact:**
- Critical security vulnerabilities
- Missing features (security, performance)
- Incompatible with modern ES deployments

**Required Fix:**
Migrate to:
- Elasticsearch 8.x official client
- Or olivere/elastic v7 (minimum)

**Breaking Changes:**
- API changes in query DSL
- Type removal in ES 7+
- Authentication changes

**Estimated Effort:** 3-5 days

---

### 7. Panic-Based Error Handling

**Location:** `app.go:181`, `container.go:79,135,179,230`

**Problem:**
```go
// app.go:181
if hasError != nil {
    logrus.Panicln("failed flushing")  // ❌ Crashes entire service
}

// container.go:230
go func() {
    <-this.Stop
    ch.Close()
    con.Close()
    os.Exit(1)  // ❌ Abrupt termination
}()
```

**Impact:**
- Entire service crashes on single flush failure
- No graceful degradation
- Data loss on unexpected shutdown
- Difficult to recover from transient errors

**Required Fix:**
1. Replace panics with proper error returns
2. Implement circuit breaker pattern
3. Add graceful shutdown with drain period
4. Retry with exponential backoff

**Estimated Effort:** 2-3 days

---

### 8. Outdated Docker Images (Security Risk)

**Location:** `Dockerfile:1,9`

**Problem:**
```dockerfile
FROM golang:1.14-alpine  # EOL, known CVEs
FROM alpine:3.11         # EOL, known CVEs
```

**Impact:**
- Known security vulnerabilities
- Missing security patches
- Fails security scans in CI/CD

**Required Fix:**
```dockerfile
FROM golang:1.21-alpine
FROM alpine:3.19
```

**Estimated Effort:** 30 minutes + testing

---

### 9. No Graceful Shutdown

**Location:** `cmd/main.go:61-67`, `container.go:226-231`

**Problem:**
- Immediate `os.Exit(1)` on shutdown
- No buffer drain
- Pending messages lost

**Impact:**
- Data loss during deployments
- Dirty shutdown in Kubernetes
- RabbitMQ messages not ACKed

**Required Fix:**
Implement graceful shutdown:
1. Stop consuming new messages
2. Drain buffer with timeout
3. Close connections cleanly
4. Exit with proper code

**Estimated Effort:** 1 day

---

### 10. Failing Tests

**Location:** `action/element_test.go:28,46`, `container_test.go:19`

**Problem:**
```
--- FAIL: TestBulkCommandBuiler (0.01s)
    element_test.go:28: wrong command line
--- FAIL: TestCreateUpdateRequest (0.00s)
    element_test.go:46: wrong command line
```

**Impact:**
- Cannot verify correctness
- CI/CD pipeline broken
- Regression risk

**Required Fix:**
1. Fix broken tests
2. Add missing assertions
3. Mock external dependencies
4. Achieve >80% coverage

**Estimated Effort:** 1-2 days

---

### 11. Global Mutex Anti-Pattern

**Location:** `container.go:21`, `input-rabbitmq.go:44`, `app.go:59`

**Problem:**
```go
var bufferMutext sync.Mutex  // ❌ Global variable (also typo)

// Used in multiple places:
bufferMutext.Lock()
```

**Impact:**
- Violates encapsulation
- Makes testing difficult
- Hard to reason about concurrency
- Name typo: "Mutext" → "Mutex"

**Required Fix:**
Move mutex to App struct:
```go
type App struct {
    bufferMutex sync.Mutex
    // ...
}
```

**Estimated Effort:** 2-3 hours

---

### 12. Deprecated Travis CI

**Location:** `.travis.yml:1`

**Problem:**
```yaml
dist: trusty  # Ubuntu 14.04, EOL April 2019
```

**Impact:**
- CI/CD pipeline likely broken
- Travis CI changed pricing in 2020
- No automated testing

**Required Fix:**
Migrate to GitHub Actions:
```yaml
# .github/workflows/test.yml
name: Test
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      rabbitmq:
        image: rabbitmq:3-management
      elasticsearch:
        image: elasticsearch:8.11.0
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-go@v4
        with:
          go-version: '1.21'
      - run: go test -race -v ./...
```

**Estimated Effort:** 2-3 hours

---

## 🟡 MEDIUM PRIORITY ISSUES

### 13. Typo in Function Names

**Location:** `input-unbulkable.go:14,37`

**Problem:**
```go
func hanldeUpdateByQuery(...)  // ❌ hanLde → hanDle
func hanldeDeleteByQuery(...)  // ❌
```

**Required Fix:**
Rename to `handleUpdateByQuery`, `handleDeleteByQuery`

**Estimated Effort:** 10 minutes

---

### 14. Memory Leak in Slice Clearing

**Location:** `input-rabbitmq.go:91`

**Problem:**
```go
this.tags = this.tags[:0]  // ❌ Keeps underlying array
```

**Impact:**
- Memory not released
- Grows unbounded over time

**Required Fix:**
```go
this.tags = nil  // Or this.tags = []uint64{}
```

**Estimated Effort:** 5 minutes

---

### 15. Deprecated io/ioutil

**Location:** `e2e_test.go:7`

**Problem:**
```go
import "io/ioutil"  // Deprecated since Go 1.16
```

**Required Fix:**
```go
import (
    "io"
    "os"
)
// Replace ioutil.ReadFile with os.ReadFile
```

**Estimated Effort:** 10 minutes

---

### 16. No Context Timeouts

**Location:** Throughout codebase

**Problem:**
Contexts passed without deadlines:
```go
func (this *App) Run(ctx context.Context, ...)  // No timeout
```

**Impact:**
- Operations can hang indefinitely
- No timeout on ES requests
- Resource leaks

**Required Fix:**
```go
ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()
```

**Estimated Effort:** 1 day

---

### 17. Hard-Coded Retry Logic

**Location:** `container.go:22-30`, `input-unbulkable.go:20,43`

**Problem:**
```go
var retriesInterval = []time.Duration{
    15 * time.Second,
    30 * time.Second,
    // ...
}
```

**Impact:**
- Not configurable per environment
- Cannot adjust for SLA requirements

**Required Fix:**
Add configuration:
```go
RETRY_INTERVALS=15s,30s,60s
MAX_RETRIES=7
```

**Estimated Effort:** 2-3 hours

---

### 18. Missing Health Check Endpoint

**Location:** Mentioned in README, not implemented

**Problem:**
- README mentions `ADMIN_PORT` but no implementation
- Cannot verify service health

**Required Fix:**
Implement HTTP health endpoint:
```go
http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
    // Check ES connection
    // Check RabbitMQ connection
    // Check buffer status
    json.NewEncoder(w).Encode(map[string]string{
        "status": "healthy",
        "es": "connected",
        "rabbitmq": "connected",
    })
})
```

**Estimated Effort:** 3-4 hours

---

### 19. No Metrics/Observability

**Location:** Entire codebase

**Problem:**
- No Prometheus metrics
- Limited structured logging
- DataDog integration incomplete

**Required Fix:**
Add metrics:
- `es_writer_messages_processed_total{status="success|failure"}`
- `es_writer_flush_duration_seconds`
- `es_writer_buffer_size`
- `es_writer_elasticsearch_errors_total{type}`

**Estimated Effort:** 1-2 days

---

### 20. Inconsistent Error Handling

**Location:** `action/element.go:124-178`

**Problem:**
```go
func (e *Element) IndicesCreateService(client *elastic.Client) (*elastic.IndicesCreateService, error) {
    req := elastic.NewIndicesCreateService(client)
    req.Index(e.Index)
    req.BodyJson(e.Body)
    return req, nil  // ❌ Always returns nil error
}
```

**Impact:**
- Errors not wrapped with context
- Difficult to debug issues

**Required Fix:**
Use `fmt.Errorf` with `%w` for error wrapping

**Estimated Effort:** 2-3 hours

---

### 21. Missing Documentation

**Location:** Entire codebase

**Problem:**
- No godoc comments on exported types
- No inline documentation
- README examples outdated

**Required Fix:**
Add godoc comments:
```go
// App handles consuming messages from RabbitMQ and writing to Elasticsearch.
// It batches messages and flushes them periodically or when the buffer is full.
type App struct {
    // ...
}
```

**Estimated Effort:** 1 day

---

## 🟢 LOW PRIORITY ISSUES

### 22. No Security Scanning in CI/CD

**Location:** CI/CD pipeline

**Problem:**
- No dependency scanning
- No vulnerability scanning

**Required Fix:**
Add to GitHub Actions:
- Dependabot
- Snyk or Trivy scanning
- gosec for Go security linting

**Estimated Effort:** 2-3 hours

---

## 📊 Prioritized Action Plan

### Phase 1: Critical Fixes (Week 1)
**Total Effort:** 3-5 days

1. ✅ **Rotate exposed credentials immediately**
2. ✅ **Remove password logging**
3. ✅ **Add .env to .gitignore**
4. ✅ **Implement write confirmation logic** (highest impact)
5. ✅ **Fix global mutex and typos**

### Phase 2: High Priority (Week 2-3)
**Total Effort:** 7-10 days

1. ✅ **Update Go to 1.21+**
2. ✅ **Update Docker images**
3. ✅ **Fix panic-based error handling**
4. ✅ **Implement graceful shutdown**
5. ✅ **Fix failing tests**
6. ✅ **Migrate to GitHub Actions**

### Phase 3: Medium Priority (Week 4-5)
**Total Effort:** 5-7 days

1. ✅ **Migrate to modern Elasticsearch client**
2. ✅ **Add context timeouts**
3. ✅ **Implement health check endpoint**
4. ✅ **Add metrics/observability**
5. ✅ **Make retry logic configurable**
6. ✅ **Add documentation**

### Phase 4: Long-term Improvements
1. ✅ **Add security scanning**
2. ✅ **Increase test coverage to >80%**
3. ✅ **Performance benchmarks**
4. ✅ **Integration tests with testcontainers**

---

## 🔧 Detailed Implementation: Write Confirmation Logic

### Current Architecture (Broken)

```
RabbitMQ Message → Parse → Buffer → Flush → ES → ACK (always)
                                              ↓
                                         Log errors
                                    (but don't act on them)
```

### Proposed Architecture

```
RabbitMQ Message → Parse → Buffer with DeliveryTag Tracking
                     ↓
                  Flush → ES Bulk API
                     ↓
            Parse Response Item-by-Item
                     ↓
        ┌────────────┴────────────┐
        ↓                         ↓
    Success                   Failure
        ↓                         ↓
    ACK Message            Check Error Type
                                  ↓
                        ┌─────────┴─────────┐
                        ↓                   ↓
                  Retriable          Permanent
                        ↓                   ↓
                  NACK+Requeue      Dead Letter Queue
```

### Implementation Changes

#### 1. Track Delivery Tags per Buffer Item

**File:** `input-rabbitmq.go`

```go
type RabbitMqInput struct {
    ch   *amqp.Channel
    tags []uint64
    // NEW: Track tag → buffer index mapping
    tagToBufferIndex map[uint64]int
}
```

#### 2. Update Buffer Container

**File:** `action/container.go`

```go
type Container struct {
    elements   []Element
    deliveryTags []uint64  // NEW: Track delivery tags per element
    mutex      sync.RWMutex
}

func (c *Container) Add(element Element, deliveryTag uint64) {
    c.mutex.Lock()
    defer c.mutex.Unlock()
    c.elements = append(c.elements, element)
    c.deliveryTags = append(c.deliveryTags, deliveryTag)
}
```

#### 3. Return Bulk Item Results

**File:** `app.go`

```go
type BulkItemResult struct {
    Index       int
    DeliveryTag uint64
    Success     bool
    Error       *elastic.ErrorDetails
    Retriable   bool
}

func (this *App) doFlush(ctx context.Context, bulk *elastic.BulkService) []BulkItemResult {
    res, err := bulk.Do(ctx)

    results := make([]BulkItemResult, len(this.buffer.Elements()))

    if err != nil {
        // Total failure - mark all as retriable
        for i := range results {
            results[i] = BulkItemResult{
                Index: i,
                DeliveryTag: this.buffer.DeliveryTags()[i],
                Success: false,
                Retriable: this.isErrorRetriable(err),
            }
        }
        return results
    }

    // Parse individual item results
    for i, rItem := range res.Items {
        for _, riValue := range rItem {
            results[i] = BulkItemResult{
                Index: i,
                DeliveryTag: this.buffer.DeliveryTags()[i],
                Success: riValue.Error == nil,
                Error: riValue.Error,
                Retriable: isItemErrorRetriable(riValue.Error),
            }
        }
    }

    return results
}

func isItemErrorRetriable(err *elastic.ErrorDetails) bool {
    if err == nil {
        return false
    }
    // Retriable errors:
    // - 429: Too Many Requests
    // - 503: Service Unavailable
    // - version_conflict_engine_exception (with retry)
    return err.Status == 429 ||
           err.Status == 503 ||
           err.Type == "version_conflict_engine_exception"
}
```

#### 4. Selective ACK/NACK

**File:** `input-rabbitmq.go`

```go
func (this *RabbitMqInput) onFlush(results []BulkItemResult) {
    for _, result := range results {
        if result.Success {
            this.ch.Ack(result.DeliveryTag, false)
        } else if result.Retriable {
            // Requeue for retry
            this.ch.Nack(result.DeliveryTag, false, true)
        } else {
            // Permanent failure - send to DLQ (don't requeue)
            this.ch.Nack(result.DeliveryTag, false, false)
            logrus.WithFields(logrus.Fields{
                "deliveryTag": result.DeliveryTag,
                "error": result.Error,
            }).Error("Permanent failure, sent to DLQ")
        }
    }

    // Clear tags after processing
    this.tags = nil
}
```

#### 5. Configure Dead Letter Queue

**File:** `container.go`

```go
func (this *Container) queueChannel(con *amqp.Connection) (*amqp.Channel, error) {
    // ... existing code ...

    // Declare dead letter exchange
    err = ch.ExchangeDeclare("es-writer-dlx", "direct", true, false, false, false, nil)
    if err != nil {
        return nil, err
    }

    // Declare DLQ
    _, err = ch.QueueDeclare(
        "es-writer-dlq",
        true,  // durable
        false, // delete when unused
        false, // exclusive
        false, // no-wait
        nil,
    )
    if err != nil {
        return nil, err
    }

    // Bind DLQ to DLX
    err = ch.QueueBind("es-writer-dlq", "#", "es-writer-dlx", false, nil)
    if err != nil {
        return nil, err
    }

    // Declare main queue with DLX
    _, err = ch.QueueDeclare(
        *this.QueueName,
        false,
        false,
        false,
        false,
        amqp.Table{
            "x-dead-letter-exchange": "es-writer-dlx",
        },
    )

    return ch, nil
}
```

### Testing the Fix

**File:** `app_test.go` (new file)

```go
func TestWriteConfirmation_PartialFailure(t *testing.T) {
    // Test that partial failures don't ACK all messages
    // Mock ES to return mix of success/failure
    // Verify correct messages are ACKed/NACKed
}

func TestWriteConfirmation_TotalFailure(t *testing.T) {
    // Test that connection errors don't ACK any messages
}

func TestWriteConfirmation_RetriableErrors(t *testing.T) {
    // Test that 429/503 errors trigger NACK+requeue
}
```

---

## 📈 Metrics to Track

After implementing fixes, monitor:

1. **Data Integrity:**
   - `es_writer_ack_rate` - should be <100% (some failures expected)
   - `es_writer_nack_rate` - track requeue rate
   - `es_writer_dlq_rate` - track permanent failures

2. **Performance:**
   - `es_writer_flush_duration_seconds` - p50, p95, p99
   - `es_writer_buffer_size` - average and max

3. **Reliability:**
   - `es_writer_es_errors_total{type, status}` - break down by error type
   - `es_writer_panic_total` - should be 0 after fixes

---

## 🎯 Success Criteria

### Must Have (Phase 1-2):
- ✅ No data loss under normal operations
- ✅ No exposed credentials
- ✅ Tests passing
- ✅ Modern Go version (1.21+)
- ✅ Graceful shutdown

### Should Have (Phase 3):
- ✅ Elasticsearch 8.x support
- ✅ Health check endpoint
- ✅ Basic metrics (Prometheus)
- ✅ >70% test coverage

### Nice to Have (Phase 4):
- ✅ Integration tests
- ✅ Performance benchmarks
- ✅ Security scanning
- ✅ >90% test coverage

---

## 📚 References

- [Elasticsearch Bulk API](https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html)
- [RabbitMQ Acknowledgements](https://www.rabbitmq.com/confirms.html)
- [Go Concurrency Patterns](https://go.dev/blog/pipelines)
- [Graceful Shutdown in Go](https://pkg.go.dev/os/signal)

---

**End of Review**
