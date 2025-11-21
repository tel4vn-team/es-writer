package es_writer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"es-writer/action"

	"github.com/sirupsen/logrus"
	"gopkg.in/olivere/elastic.v5"
)

type PushCallback func(context.Context, []byte, uint64) (error, bool, bool)

// BulkItemResult represents the result of a single bulk operation
type BulkItemResult struct {
	Index       int
	DeliveryTag uint64
	Success     bool
	Error       *elastic.ErrorDetails
	Retriable   bool
}

type App struct {
	debug bool

	// RabbitMQ
	rabbit      *RabbitMqInput
	buffer      *action.Container
	bufferMutex sync.Mutex
	count       int

	// message filtering
	urlContains    string
	urlNotContains string

	// ElasticSearch
	es      *elastic.Client
	bulk    *elastic.BulkProcessor
	refresh string
}

func (this *App) Run(ctx context.Context, container Container) {
	handler := this.push()

	eg := errgroup.Group{}
	eg.Go(func() error { return this.rabbit.start(ctx, container, handler, &this.bufferMutex) })
	eg.Go(func() error { return this.loop(ctx, container) })
	err := eg.Wait()
	if nil != err {
		logrus.WithError(err).Errorln("application exit")
	}
}

func (this *App) loop(ctx context.Context, container Container) error {
	ticker := time.NewTicker(*container.TickInterval)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-ticker.C:
			if this.buffer.Length() > 0 {
				this.bufferMutex.Lock()
				this.flush(ctx)
				this.bufferMutex.Unlock()
			}
		}
	}

}

func (this *App) push() PushCallback {
	return func(ctx context.Context, body []byte, deliveryTag uint64) (error, bool, bool) {
		buffer := false
		ack := false
		element, err := action.NewElement(body)
		if err != nil {
			return err, ack, buffer
		}

		// message filtering: Don't process if not contains expecting text.
		if "" != this.urlContains {
			if !strings.Contains(element.Uri, this.urlContains) {
				return nil, true, false
			}
		}

		// message filtering: Don't process if contains unexpecting text.
		if "" != this.urlNotContains {
			if strings.Contains(element.Uri, this.urlNotContains) {
				return nil, true, false
			}
		}

		// Not all requests are bulkable
		requestType := element.RequestType()
		if "bulkable" != requestType {
			if this.buffer.Length() > 0 {
				this.flush(ctx)
			}

			err = this.handleUnbulkableRequest(ctx, requestType, element)
			ack = err == nil

			return err, ack, buffer
		}

		// Add element with delivery tag
		this.buffer.Add(element, deliveryTag)

		if this.buffer.Length() < this.count {
			buffer = true

			return nil, ack, buffer
		}

		this.flush(ctx)

		return nil, ack, buffer
	}
}

func (this *App) handleUnbulkableRequest(ctx context.Context, requestType string, element action.Element) error {
	switch requestType {
	case "update_by_query":
		return hanldeUpdateByQuery(ctx, this.es, element, requestType)

	case "delete_by_query":
		return hanldeDeleteByQuery(ctx, this.es, element, requestType)

	case "indices_create":
		return handleIndicesCreate(ctx, this.es, element)

	case "indices_delete":
		return handleIndicesDelete(ctx, this.es, element)

	case "indices_alias":
		return handleIndicesAlias(ctx, this.es, element)

	default:
		return fmt.Errorf("unsupported request type: %s", requestType)
	}
}

func (this *App) flush(ctx context.Context) {
	bulk := this.es.Bulk().Refresh(this.refresh)

	for _, element := range this.buffer.Elements() {
		bulk.Add(element)
	}

	// Get per-item results from Elasticsearch
	results := this.doFlush(ctx, bulk)

	// Clear buffer before ACK/NACK
	this.buffer.Clear()

	// Selectively ACK/NACK based on ES response
	this.rabbit.onFlush(results)
}

func (this *App) doFlush(ctx context.Context, bulk *elastic.BulkService) []BulkItemResult {
	var hasError error
	var retriableError bool
	var res *elastic.BulkResponse

	deliveryTags := this.buffer.DeliveryTags()
	results := make([]BulkItemResult, len(deliveryTags))

	for _, retry := range retriesInterval {
		res, hasError = bulk.Do(ctx)

		if hasError != nil {
			if this.isErrorRetriable(hasError) {
				retriableError = true
				time.Sleep(retry)
				continue
			} else {
				retriableError = false
				break
			}
		}

		// Success - parse individual item results
		return this.parseBulkResponse(res, deliveryTags)
	}

	// Total failure - mark all items as failed
	if hasError != nil {
		logrus.
			WithError(hasError).
			WithField("retriable", retriableError).
			Errorln("failed flushing to Elasticsearch")

		for i := range results {
			results[i] = BulkItemResult{
				Index:       i,
				DeliveryTag: deliveryTags[i],
				Success:     false,
				Retriable:   retriableError,
			}
		}
	}

	return results
}

// parseBulkResponse converts ES bulk response to per-item results
func (this *App) parseBulkResponse(res *elastic.BulkResponse, deliveryTags []uint64) []BulkItemResult {
	results := make([]BulkItemResult, len(deliveryTags))

	for i, rItem := range res.Items {
		result := BulkItemResult{
			Index:       i,
			DeliveryTag: deliveryTags[i],
			Success:     true,
			Retriable:   false,
		}

		// Check each operation type (index, update, delete)
		for opType, riValue := range rItem {
			if riValue.Error != nil {
				result.Success = false
				result.Error = riValue.Error
				result.Retriable = this.isItemErrorRetriable(riValue.Error)

				logrus.
					WithField("operation", opType).
					WithField("index", riValue.Index).
					WithField("type", riValue.Type).
					WithField("id", riValue.Id).
					WithField("deliveryTag", deliveryTags[i]).
					WithField("errorType", riValue.Error.Type).
					WithField("errorReason", riValue.Error.Reason).
					WithField("retriable", result.Retriable).
					Errorf("failed to process item %d", i)
			}
		}

		results[i] = result
	}

	logrus.
		WithField("took", res.Took).
		WithField("total", len(results)).
		WithField("succeeded", countSuccessful(results)).
		WithField("failed", len(results)-countSuccessful(results)).
		Infoln("bulk operation completed")

	return results
}

// isItemErrorRetriable determines if an individual item error can be retried
func (this *App) isItemErrorRetriable(err *elastic.ErrorDetails) bool {
	if err == nil {
		return false
	}

	// Retriable errors based on error type:
	// - version_conflict_engine_exception (can retry)
	// - circuit_breaking_exception (temporary)
	// - es_rejected_execution_exception (temporary)
	// - unavailable_shards_exception (temporary)
	switch err.Type {
	case "version_conflict_engine_exception",
		"circuit_breaking_exception",
		"es_rejected_execution_exception",
		"unavailable_shards_exception":
		return true
	}

	// Check if error reason contains retriable indicators
	if strings.Contains(err.Reason, "too many requests") ||
		strings.Contains(err.Reason, "service unavailable") ||
		strings.Contains(err.Reason, "unavailable") {
		return true
	}

	// Non-retriable errors:
	// - mapper_parsing_exception (wrong data type)
	// - illegal_argument_exception (invalid data)
	// - index_not_found_exception (index deleted)
	// - strict_dynamic_mapping_exception (mapping issue)
	return false
}

// countSuccessful counts how many items succeeded
func countSuccessful(results []BulkItemResult) int {
	count := 0
	for _, r := range results {
		if r.Success {
			count++
		}
	}
	return count
}

func (this *App) isErrorRetriable(err error) bool {
	retriable := false

	if strings.Contains(err.Error(), "no available connection") {
		retriable = true
	} else if strings.HasPrefix(err.Error(), "Post") {
		if strings.HasSuffix(err.Error(), "EOF") {
			retriable = true
		}
	}

	if retriable {
		logrus.WithError(err).Warningln("failed flushing")
	}

	return retriable
}

