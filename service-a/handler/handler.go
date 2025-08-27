package service_a

import (
	"context"
	"encoding/json"
	"github.com/dapr/go-sdk/client"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"net/http"
	"time"
)

const (
	pubsubName   = "messagebus"
	requestTopic = "work-request"
)

type APIHandler struct {
	Logger     *otelzap.Logger
	Tracer     trace.Tracer
	DaprClient client.Client
	NatsConn   *nats.Conn
}

func (h *APIHandler) ProcessHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	h.Logger.Ctx(ctx).Info("Received request")

	ctx, logicSpan := h.Tracer.Start(ctx, "emulate-business-logic")
	time.Sleep(50 * time.Millisecond)
	logicSpan.End()

	h.Logger.Ctx(ctx).Info("Emulated business logic completed")

	ctx, publishSpan := h.Tracer.Start(ctx, "dapr-publish")

	replyTopic := "response-" + uuid.New().String()
	message := map[string]string{
		"message":  "process this data",
		replyTopic: replyTopic,
	}

	if err := h.DaprClient.PublishEvent(ctx, pubsubName, requestTopic, message); err != nil {
		h.Logger.Ctx(ctx).Error("Failed to publish event via Dapr", zap.Error(err))
		http.Error(w, "Failed to publish event via Dapr", http.StatusInternalServerError)
		return
	}
	publishSpan.End()

	h.Logger.Ctx(ctx).Info("Published request to worker", zap.String("replyTopic", replyTopic))

	ctx, waitSpan := h.Tracer.Start(ctx, "wait-for-nats-response")
	defer waitSpan.End()

	responseChan := make(chan *nats.Msg, 1)
	sub, err := h.NatsConn.ChanSubscribe(replyTopic, responseChan)
	if err != nil {
		h.Logger.Ctx(ctx).Error("Failed to subscribe directly to NATS", zap.Error(err))
		http.Error(w, "Failed to subscribe to NATS", http.StatusInternalServerError)
		return
	}
	defer sub.Unsubscribe()

	h.Logger.Ctx(ctx).Info("Waiting for response on direct NATS subscription")

	var responseMsg *nats.Msg
	select {
	case responseMsg = <-responseChan:
		h.Logger.Ctx(ctx).Info("Received response from NATS via direct subscription", zap.String("replyTopic", replyTopic))
	case <-time.After(10 * time.Second):
		h.Logger.Ctx(ctx).Error("Timed out waiting for response from NATS", zap.String("replyTopic", replyTopic))
		http.Error(w, "Timed out waiting for response from NATS", http.StatusGatewayTimeout)
		return
	}

	finalCtx := h.extractTraceContent(ctx, responseMsg.Data)

	_, finalSpan := h.Tracer.Start(finalCtx, "process-worker-response")
	time.Sleep(50 * time.Millisecond)
	finalSpan.End()

	h.Logger.Ctx(finalCtx).Info("Emulated business logic completed")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Request processed successfully!"))
}

func (h *APIHandler) extractTraceContent(ctx context.Context, data []byte) context.Context {
	var cloudEvent map[string]interface{}
	if err := json.Unmarshal(data, &cloudEvent); err != nil {
		h.Logger.Ctx(ctx).Warn("Failed to unmarshal CloudEvent from NATS, trace context may be lost", zap.Error(err))
		return ctx
	}

	if traceparent, ok := cloudEvent["traceparent"].(string); ok {
		carrier := propagation.MapCarrier{"traceparent": traceparent}
		propagator := otel.GetTextMapPropagator()
		h.Logger.Ctx(ctx).Info("Successfully extracted trace context from NATS message")
		return propagator.Extract(ctx, carrier)
	}

	h.Logger.Ctx(ctx).Warn("Failed to extract trace context from NATS message")
	return ctx
}
