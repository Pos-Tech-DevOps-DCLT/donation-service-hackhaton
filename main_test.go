package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sqs"
)

const (
	insertSQL = "INSERT INTO donations (ngo_id, amount, donor_name, status) VALUES ($1, $2, $3, $4) " +
		"RETURNING id, created_at"
	selectSQL = "SELECT id, ngo_id, amount, donor_name, status, created_at FROM donations ORDER BY id DESC"

	testQueueURL = "https://sqs.us-east-1.amazonaws.com/000000000000/donations-test"
)

var fixedTime = time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

// ---------- helpers ----------

// newTestApp returns an App backed by sqlmock (no real database) and without SQS.
func newTestApp(t *testing.T) (*App, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet sqlmock expectations: %v", err)
		}
		db.Close()
	})
	return &App{DB: db}, mock
}

// fakeSQS starts a local HTTP server that impersonates the SQS endpoint and returns a
// client pointing at it, with static fake credentials. Nothing leaves the machine.
func fakeSQS(t *testing.T, handler http.HandlerFunc) *sqs.SQS {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Endpoint:    aws.String(srv.URL),
		Credentials: credentials.NewStaticCredentials("testing", "testing", "testing"),
		MaxRetries:  aws.Int(0),
	})
	if err != nil {
		t.Fatalf("session.NewSession: %v", err)
	}
	return sqs.New(sess)
}

// captureLog redirects the standard logger for the duration of the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

func do(handler http.HandlerFunc, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

func expectInsert(mock sqlmock.Sqlmock, ngoID int, amount float64, donor string) *sqlmock.ExpectedQuery {
	return mock.ExpectQuery(insertSQL).WithArgs(ngoID, amount, donor, "APPROVED")
}

// ---------- GET /health ----------

func TestHealthHandler_ReturnsOKWithServiceName(t *testing.T) {
	app, _ := newTestApp(t)

	rec := do(app.HealthHandler, http.MethodGet, "/health", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var got map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON %q: %v", rec.Body.String(), err)
	}
	want := map[string]string{"status": "ok", "service": "donation-service"}
	if got["status"] != want["status"] || got["service"] != want["service"] || len(got) != 2 {
		t.Errorf("body = %v, want %v", got, want)
	}
}

// ---------- POST /donations ----------

func TestCreateDonation_Returns201WithInsertedRow(t *testing.T) {
	app, mock := newTestApp(t)
	expectInsert(mock, 7, 150.5, "Maria").
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(42, fixedTime))

	rec := do(app.DonationHandler, http.MethodPost, "/donations",
		`{"ngo_id":7,"amount":150.5,"donor_name":"Maria"}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var got Donation
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	want := Donation{ID: 42, NgoID: 7, Amount: 150.5, DonorName: "Maria", Status: "APPROVED", CreatedAt: fixedTime}
	if got != want {
		t.Errorf("body = %+v, want %+v", got, want)
	}
}

func TestCreateDonation_IgnoresClientStatusAndAlwaysApproves(t *testing.T) {
	app, mock := newTestApp(t)
	expectInsert(mock, 1, 10, "Ana").
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(1, fixedTime))

	rec := do(app.DonationHandler, http.MethodPost, "/donations",
		`{"ngo_id":1,"amount":10,"donor_name":"Ana","status":"REJECTED","id":999}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	var got Donation
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if got.Status != "APPROVED" || got.ID != 1 {
		t.Errorf("got status=%q id=%d, want APPROVED and the DB id 1", got.Status, got.ID)
	}
}

func TestCreateDonation_AcceptsBodyWithoutContentTypeHeader(t *testing.T) {
	// Observed behaviour: the handler never checks Content-Type, so a POST without
	// "Content-Type: application/json" is decoded normally.
	app, mock := newTestApp(t)
	expectInsert(mock, 2, 5, "Bia").
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(3, fixedTime))

	req := httptest.NewRequest(http.MethodPost, "/donations", strings.NewReader(`{"ngo_id":2,"amount":5,"donor_name":"Bia"}`))
	req.Header.Del("Content-Type")
	rec := httptest.NewRecorder()
	app.DonationHandler(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
}

func TestCreateDonation_Returns400ForInvalidPayload(t *testing.T) {
	cases := map[string]string{
		"empty body":        "",
		"malformed json":    `{"ngo_id":`,
		"not an object":     `"just a string"`,
		"wrong field types": `{"ngo_id":"seven","amount":"ten"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			app, _ := newTestApp(t) // no DB expectation: nothing may be inserted

			rec := do(app.DonationHandler, http.MethodPost, "/donations", body)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"Payload inválido"}` {
				t.Errorf("body = %q", got)
			}
		})
	}
}

func TestCreateDonation_ErrorResponsesAreServedAsTextPlain(t *testing.T) {
	// Observed behaviour: http.Error overrides the Content-Type set at the top of the
	// handler, so JSON error bodies go out as text/plain.
	app, _ := newTestApp(t)

	rec := do(app.DonationHandler, http.MethodPost, "/donations", "{")

	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/plain; charset=utf-8", ct)
	}
}

func TestCreateDonation_AcceptsEmptyObjectAndInvalidValues(t *testing.T) {
	// Known gap, documented and not fixed: there is no input validation. "{}" (ngo_id 0,
	// amount 0, no donor) and negative amounts are inserted and approved. Expected: 400.
	cases := map[string]struct {
		body   string
		ngoID  int
		amount float64
		donor  string
	}{
		"empty object":    {`{}`, 0, 0, ""},
		"negative amount": {`{"ngo_id":1,"amount":-50,"donor_name":"X"}`, 1, -50, "X"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			app, mock := newTestApp(t)
			expectInsert(mock, tc.ngoID, tc.amount, tc.donor).
				WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(1, fixedTime))

			rec := do(app.DonationHandler, http.MethodPost, "/donations", tc.body)

			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201 (current behaviour)", rec.Code)
			}
		})
	}
}

func TestCreateDonation_Returns500WhenInsertFails(t *testing.T) {
	app, mock := newTestApp(t)
	logs := captureLog(t)
	expectInsert(mock, 7, 10, "Maria").WillReturnError(errors.New("connection reset"))

	rec := do(app.DonationHandler, http.MethodPost, "/donations", `{"ngo_id":7,"amount":10,"donor_name":"Maria"}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"Erro interno"}` {
		t.Errorf("body = %q", got)
	}
	if !strings.Contains(logs.String(), "Erro ao salvar doação: connection reset") {
		t.Errorf("log = %q, want the DB error to be logged", logs.String())
	}
}

func TestCreateDonation_PublishesEventToSQSWhenEnabled(t *testing.T) {
	received := make(chan url2body, 1)
	svc := fakeSQS(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- url2body{target: r.Header.Get("X-Amz-Target"), body: string(b)}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = w.Write([]byte(`{"MessageId":"m-1","MD5OfMessageBody":"x"}`))
	})
	app, mock := newTestApp(t)
	app.SqsSvc, app.SqsQueueURL = svc, testQueueURL
	expectInsert(mock, 7, 25, "Maria").
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(42, fixedTime))

	rec := do(app.DonationHandler, http.MethodPost, "/donations", `{"ngo_id":7,"amount":25,"donor_name":"Maria"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}

	// The event is sent in a goroutine; block on the fake endpoint instead of sleeping.
	var req url2body
	select {
	case req = <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("SQS SendMessage was never called")
	}
	if !strings.HasSuffix(req.target, ".SendMessage") {
		t.Errorf("X-Amz-Target = %q, want ...SendMessage", req.target)
	}
	var payload struct{ QueueUrl, MessageBody string }
	if err := json.Unmarshal([]byte(req.body), &payload); err != nil {
		t.Fatalf("SQS request is not JSON: %v (%s)", err, req.body)
	}
	if payload.QueueUrl != testQueueURL {
		t.Errorf("QueueUrl = %q, want %q", payload.QueueUrl, testQueueURL)
	}
	var event Donation
	if err := json.Unmarshal([]byte(payload.MessageBody), &event); err != nil {
		t.Fatalf("MessageBody is not a Donation: %v", err)
	}
	want := Donation{ID: 42, NgoID: 7, Amount: 25, DonorName: "Maria", Status: "APPROVED", CreatedAt: fixedTime}
	if event != want {
		t.Errorf("event = %+v, want %+v", event, want)
	}
}

type url2body struct{ target, body string }

func TestCreateDonation_DoesNotPublishEventWhenInsertFails(t *testing.T) {
	calls := make(chan struct{}, 1)
	svc := fakeSQS(t, func(w http.ResponseWriter, r *http.Request) { calls <- struct{}{} })
	app, mock := newTestApp(t)
	captureLog(t)
	app.SqsSvc, app.SqsQueueURL = svc, testQueueURL
	expectInsert(mock, 1, 1, "X").WillReturnError(errors.New("boom"))

	do(app.DonationHandler, http.MethodPost, "/donations", `{"ngo_id":1,"amount":1,"donor_name":"X"}`)

	// The handler returns before any goroutine would start, so a synchronous check suffices.
	select {
	case <-calls:
		t.Fatal("SQS must not be called when the insert fails")
	default:
	}
}

func TestSendNotificationEvent_LogsErrorWhenSQSFails(t *testing.T) {
	svc := fakeSQS(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}`))
	})
	app := &App{SqsSvc: svc, SqsQueueURL: testQueueURL}
	logs := captureLog(t)

	app.sendNotificationEvent(context.Background(), Donation{ID: 1}) // called synchronously: deterministic

	if !strings.Contains(logs.String(), "Falha ao despachar evento SQS") {
		t.Errorf("log = %q, want SQS failure to be logged", logs.String())
	}
}

// ---------- GET /donations ----------

func TestListDonations_Returns200WithRowsInQueryOrder(t *testing.T) {
	app, mock := newTestApp(t)
	cols := []string{"id", "ngo_id", "amount", "donor_name", "status", "created_at"}
	mock.ExpectQuery(selectSQL).WillReturnRows(sqlmock.NewRows(cols).
		AddRow(2, 7, 50.0, "Maria", "APPROVED", fixedTime).
		AddRow(1, 3, 10.5, "João", "APPROVED", fixedTime.Add(-time.Hour)))

	rec := do(app.DonationHandler, http.MethodGet, "/donations", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var got []Donation
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	want := []Donation{
		{ID: 2, NgoID: 7, Amount: 50, DonorName: "Maria", Status: "APPROVED", CreatedAt: fixedTime},
		{ID: 1, NgoID: 3, Amount: 10.5, DonorName: "João", Status: "APPROVED", CreatedAt: fixedTime.Add(-time.Hour)},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("body = %+v, want %+v", got, want)
	}
}

func TestListDonations_QueryOrdersByIDDescending(t *testing.T) {
	db, mock, err := sqlmock.New() // default regex matcher, independent of the exact SELECT list
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery(`(?i)FROM donations\s+ORDER BY id DESC$`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "ngo_id", "amount", "donor_name", "status", "created_at"}))

	rec := do((&App{DB: db}).DonationHandler, http.MethodGet, "/donations", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestListDonations_ReturnsEmptyArrayNotNullWhenTableIsEmpty(t *testing.T) {
	app, mock := newTestApp(t)
	mock.ExpectQuery(selectSQL).
		WillReturnRows(sqlmock.NewRows([]string{"id", "ngo_id", "amount", "donor_name", "status", "created_at"}))

	rec := do(app.DonationHandler, http.MethodGet, "/donations", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != "[]" {
		t.Errorf("body = %q, want []", got)
	}
}

func TestListDonations_Returns500WhenQueryFails(t *testing.T) {
	app, mock := newTestApp(t)
	mock.ExpectQuery(selectSQL).WillReturnError(errors.New("db down"))

	rec := do(app.DonationHandler, http.MethodGet, "/donations", "")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"Erro interno"}` {
		t.Errorf("body = %q", got)
	}
}

func TestListDonations_SilentlyReturnsZeroValuesWhenRowScanFails(t *testing.T) {
	// Known bug, documented and not fixed: the rows.Scan error is ignored, so a row that
	// cannot be scanned is returned as a zero-valued donation with 200. Expected: 500.
	app, mock := newTestApp(t)
	mock.ExpectQuery(selectSQL).WillReturnRows(
		sqlmock.NewRows([]string{"id", "ngo_id", "amount", "donor_name", "status", "created_at"}).
			AddRow("not-an-int", 7, 10.0, "Maria", "APPROVED", fixedTime))

	rec := do(app.DonationHandler, http.MethodGet, "/donations", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (current behaviour)", rec.Code)
	}
	var got []Donation
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if len(got) != 1 || got[0].ID != 0 {
		t.Errorf("body = %+v, want one donation with id 0", got)
	}
}

func TestListDonations_IgnoresIterationErrors(t *testing.T) {
	// Known bug, documented and not fixed: rows.Err() is never checked, so an error in
	// the middle of the result set returns a truncated list with 200. Expected: 500.
	app, mock := newTestApp(t)
	mock.ExpectQuery(selectSQL).WillReturnRows(
		sqlmock.NewRows([]string{"id", "ngo_id", "amount", "donor_name", "status", "created_at"}).
			AddRow(2, 7, 10.0, "Maria", "APPROVED", fixedTime).
			AddRow(1, 7, 10.0, "João", "APPROVED", fixedTime).
			RowError(1, errors.New("connection lost")))

	rec := do(app.DonationHandler, http.MethodGet, "/donations", "")

	var got []Donation
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if rec.Code != http.StatusOK || len(got) != 1 {
		t.Errorf("status=%d len=%d, want 200 and 1 item (current behaviour)", rec.Code, len(got))
	}
}

// ---------- other methods ----------

func TestDonationHandler_Returns405ForUnsupportedMethods(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			app, _ := newTestApp(t)

			rec := do(app.DonationHandler, method, "/donations", "")

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want 405", rec.Code)
			}
			if rec.Header().Get("Allow") != "" {
				t.Errorf("Allow header unexpectedly set") // documents that no Allow header is sent
			}
		})
	}
}

// ---------- startup (main) ----------

// main() calls log.Fatal, which exits the process, so it runs in a child copy of the test
// binary. TestMainHelperProcess is the entry point for that child and is a no-op otherwise.
func TestMainHelperProcess(t *testing.T) {
	if os.Getenv("GO_TEST_RUN_MAIN") != "1" {
		t.Skip("helper for startup tests")
	}
	main()
}

func runMain(t *testing.T, env ...string) (exitCode int, stderr string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMainHelperProcess$")
	cmd.Dir = t.TempDir() // no .env file here, so godotenv cannot inject values
	cmd.Env = append(cleanEnv(), append([]string{"GO_TEST_RUN_MAIN=1"}, env...)...)
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	err := cmd.Run()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), errBuf.String()
	}
	if err != nil {
		t.Fatalf("running main: %v", err)
	}
	return 0, errBuf.String()
}

func cleanEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		key := strings.SplitN(kv, "=", 2)[0]
		switch key {
		case "DATABASE_URL", "PORT", "AWS_SQS_URL", "AWS_REGION", "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD",
			"PGDATABASE", "PGSERVICE", "PGPASSFILE":
			continue
		}
		out = append(out, kv)
	}
	return out
}

func TestMain_ExitsWithCode1WhenDatabaseURLIsMissing(t *testing.T) {
	code, stderr := runMain(t)

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr)
	}
	if !strings.Contains(stderr, "DATABASE_URL é obrigatória") {
		t.Errorf("stderr = %q", stderr)
	}
}

func TestMain_ExitsWithCode1WhenDatabaseIsUnreachable(t *testing.T) {
	// Port 1 on loopback refuses the connection immediately: no external network involved.
	code, stderr := runMain(t, "DATABASE_URL=postgres://test:test@127.0.0.1:1/test?sslmode=disable&connect_timeout=2")

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr)
	}
	// Known bug, documented and not fixed: when sql.Open succeeds but Ping fails, the
	// Ping error is discarded and the log prints "<nil>" instead of the real cause.
	if !strings.Contains(stderr, "Erro ao conectar ao banco de dados: <nil>") {
		t.Errorf("stderr = %q", stderr)
	}
}

func TestMain_ExitsWithCode1WhenDatabaseURLIsInvalid(t *testing.T) {
	code, stderr := runMain(t, "DATABASE_URL=::not a url::")

	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr)
	}
	if !strings.Contains(stderr, "Erro ao conectar ao banco de dados") {
		t.Errorf("stderr = %q", stderr)
	}
}
