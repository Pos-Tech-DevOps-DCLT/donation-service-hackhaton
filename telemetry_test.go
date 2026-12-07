package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/logtest"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// withTestTracer troca o TracerProvider global por um em memória e devolve
// o recorder com os spans finalizados.
func withTestTracer(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return rec
}

func TestSetupTelemetry_IsNoopWithoutEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := setupTelemetry(context.Background())
	if err != nil {
		t.Fatalf("setupTelemetry: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestSetupTelemetry_IsNoopWhenSDKDisabled(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("OTEL_SDK_DISABLED", "true")
	shutdown, err := setupTelemetry(context.Background())
	if err != nil {
		t.Fatalf("setupTelemetry: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestSetupTelemetry_InitializesProvidersWithEndpoint(t *testing.T) {
	// Collector falso: aceita qualquer export, nada sai da máquina.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
	t.Setenv("OTEL_SERVICE_NAME", "donation-service-test")
	captureLog(t)
	prevTP, prevMP := otel.GetTracerProvider(), otel.GetMeterProvider()
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetMeterProvider(prevMP) })

	shutdown, err := setupTelemetry(context.Background())
	if err != nil {
		t.Fatalf("setupTelemetry: %v", err)
	}
	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		t.Errorf("TracerProvider global = %T, want *sdktrace.TracerProvider", otel.GetTracerProvider())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestInstrumentHandler_CreatesServerSpanButSkipsHealth(t *testing.T) {
	rec := withTestTracer(t)
	h := instrumentHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), "donation-service")

	for _, path := range []string{"/health", "/donations"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1 (/health não gera span)", len(spans))
	}
	if got := spans[0].Name(); got != "GET /donations" {
		t.Errorf("span name = %q, want %q", got, "GET /donations")
	}
	if spans[0].SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", spans[0].SpanKind())
	}
}

func TestLogSeverity_InfersLevelFromMessage(t *testing.T) {
	cases := map[string]otellog.Severity{
		"Erro ao salvar doação: x":       otellog.SeverityError,
		"Falha ao despachar evento SQS":  otellog.SeverityError,
		"Aviso: métricas indisponíveis":  otellog.SeverityWarn,
		"donation-service rodando na 80": otellog.SeverityInfo,
	}
	for msg, want := range cases {
		if got, _ := logSeverity(msg); got != want {
			t.Errorf("logSeverity(%q) = %v, want %v", msg, got, want)
		}
	}
}

func TestOtelLogWriter_EmitsOneRecordPerLine(t *testing.T) {
	recorder := logtest.NewRecorder()
	w := &otelLogWriter{logger: recorder.Logger("test")}

	n, err := w.Write([]byte("Erro ao salvar doação: boom\n"))
	if err != nil || n == 0 {
		t.Fatalf("Write = %d, %v", n, err)
	}

	var records []logtest.Record
	for _, rs := range recorder.Result() {
		records = append(records, rs...)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}
	if got := records[0].Body.AsString(); got != "Erro ao salvar doação: boom" {
		t.Errorf("body = %q", got)
	}
	if records[0].Severity != otellog.SeverityError {
		t.Errorf("severity = %v, want error", records[0].Severity)
	}
}

func TestSendNotificationEvent_CreatesProducerSpanAndPropagatesTraceparent(t *testing.T) {
	rec := withTestTracer(t)
	received := make(chan string, 1)
	svc := fakeSQS(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- string(b)
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = w.Write([]byte(`{"MessageId":"m-1","MD5OfMessageBody":"x"}`))
	})
	app := &App{SqsSvc: svc, SqsQueueURL: testQueueURL}

	parentCtx, parent := otel.Tracer("test").Start(context.Background(), "POST /donations")
	app.sendNotificationEvent(parentCtx, Donation{ID: 9})
	parent.End()

	var payload struct {
		MessageAttributes map[string]struct{ StringValue string }
	}
	if err := json.Unmarshal([]byte(<-received), &payload); err != nil {
		t.Fatalf("SQS request is not JSON: %v", err)
	}
	tp := payload.MessageAttributes["traceparent"].StringValue
	if !strings.Contains(tp, parent.SpanContext().TraceID().String()) {
		t.Errorf("traceparent = %q, want trace id %s", tp, parent.SpanContext().TraceID())
	}

	var producer sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.SpanKind() == trace.SpanKindProducer {
			producer = s
		}
	}
	if producer == nil {
		t.Fatal("nenhum span PRODUCER registrado")
	}
	if producer.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Error("span PRODUCER não é filho do span da requisição")
	}
}

func TestSendNotificationEvent_MarksSpanAsErrorWhenSQSFails(t *testing.T) {
	rec := withTestTracer(t)
	svc := fakeSQS(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}`))
	})
	app := &App{SqsSvc: svc, SqsQueueURL: testQueueURL}
	captureLog(t)

	app.sendNotificationEvent(context.Background(), Donation{ID: 1})

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %+v, want 1 span com status Error", spans)
	}
}
