// Package httpapi is the payments-api HTTP layer: JSON API, status page and probes.
package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Dd1235/spe_final_project/internal/idempotency"
	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/web"
)

// Banner is the status page tagline. The evaluation demo changes this line and pushes, to show
// the new text appear on refresh with no failed requests.
const Banner = "Authorize now, capture later: every held rupee accounted for."

// Server wires the payments service to HTTP.
type Server struct {
	Svc     *payments.Service
	Log     *slog.Logger
	Version string
	Pod     string

	draining atomic.Bool
	inflight atomic.Int64
	page     *template.Template
}

// SetDraining makes /readyz fail so Kubernetes stops routing new requests here.
func (s *Server) SetDraining() { s.draining.Store(true) }

// Inflight is the number of requests being served right now.
func (s *Server) Inflight() int64 { return s.inflight.Load() }

// Handler returns the routed handler.
func (s *Server) Handler() http.Handler {
	s.page = template.Must(template.New("status.html").Funcs(template.FuncMap{
		"rupees":  Rupees,
		"shortID": func(id uuid.UUID) string { return id.String()[:8] },
	}).ParseFS(web.Templates, "templates/status.html"))

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/payments", s.createPayment)
	mux.HandleFunc("GET /v1/payments/{id}", s.getPayment)
	mux.HandleFunc("POST /v1/payments/{id}/capture", s.capturePayment)
	mux.HandleFunc("POST /v1/payments/{id}/void", s.voidPayment)
	mux.HandleFunc("POST /v1/audit/keys", s.auditKeys)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /{$}", s.statusPage)
	return s.middleware(mux)
}

// reqInfo collects fields for the access log line; handlers fill in what they know.
type reqInfo struct {
	paymentID string
	status    string // the payment's status after this request (Kibana's authorization funnel)
	keyHash   string
	replayed  bool
	errMsg    string
}

type ctxKey struct{}

func info(r *http.Request) *reqInfo {
	if ri, ok := r.Context().Value(ctxKey{}).(*reqInfo); ok {
		return ri
	}
	return &reqInfo{}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		s.inflight.Add(1)
		defer s.inflight.Add(-1)

		rid := r.Header.Get("X-Request-Id")
		if rid == "" || len(rid) > 64 {
			rid = newRequestID()
		}
		ri := &reqInfo{}
		r = r.WithContext(context.WithValue(r.Context(), ctxKey{}, ri))
		w.Header().Set("X-Request-Id", rid)
		w.Header().Set("X-App-Version", s.Version)
		w.Header().Set("X-Pod", s.Pod)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			if rec := recover(); rec != nil {
				sw.WriteHeader(http.StatusInternalServerError)
				ri.errMsg = fmt.Sprint("panic: ", rec)
			}
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			attrs := []any{
				"request_id", rid, "method", r.Method, "route", route, "status", sw.status,
				"latency_ms", float64(time.Since(start).Microseconds()) / 1000, "retried", ri.replayed,
			}
			if ri.paymentID != "" {
				attrs = append(attrs, "payment_id", ri.paymentID)
			}
			if ri.status != "" {
				attrs = append(attrs, "payment_status", ri.status)
			}
			if ri.keyHash != "" {
				attrs = append(attrs, "idempotency_key_hash", ri.keyHash)
			}
			lvl := slog.LevelInfo
			if sw.status >= 500 {
				lvl = slog.LevelError
				attrs = append(attrs, "error", ri.errMsg)
			}
			s.Log.Log(r.Context(), lvl, "http_request", attrs...)
		}()
		next.ServeHTTP(sw, r)
	})
}

func (s *Server) createPayment(w http.ResponseWriter, r *http.Request) {
	var req payments.ChargeRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	req.ClientKey = r.Header.Get("Idempotency-Key")
	ri := info(r)
	if req.ClientKey != "" {
		ri.keyHash = idempotency.KeyHash(req.ClientKey)
	}

	p, replayed, err := s.Svc.Charge(r.Context(), req)
	var verr payments.ValidationError
	switch {
	case errors.As(err, &verr):
		writeError(w, http.StatusBadRequest, verr.Msg)
		return
	case errors.Is(err, payments.ErrKeyReuse):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		ri.errMsg = err.Error()
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	ri.paymentID = p.ID.String()
	ri.status = p.Status
	ri.replayed = replayed
	code := http.StatusCreated
	if replayed {
		code = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, code, p)
}

// capturePayment settles an authorization: POST /v1/payments/{id}/capture with an
// Idempotency-Key and an optional body {"amount_minor": n} for a partial capture.
func (s *Server) capturePayment(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AmountMinor *int64 `json:"amount_minor"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 4<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	s.settle(w, r, func(id uuid.UUID, key string) (payments.Payment, bool, error) {
		return s.Svc.Capture(r.Context(), id, key, body.AmountMinor)
	})
}

// voidPayment releases an authorization: POST /v1/payments/{id}/void with an Idempotency-Key.
func (s *Server) voidPayment(w http.ResponseWriter, r *http.Request) {
	s.settle(w, r, func(id uuid.UUID, key string) (payments.Payment, bool, error) {
		return s.Svc.Void(r.Context(), id, key)
	})
}

func (s *Server) settle(w http.ResponseWriter, r *http.Request, do func(uuid.UUID, string) (payments.Payment, bool, error)) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid payment id")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	ri := info(r)
	ri.paymentID = id.String()
	if key != "" {
		ri.keyHash = idempotency.KeyHash(key)
	}
	p, replayed, err := do(id, key)
	var verr payments.ValidationError
	switch {
	case errors.As(err, &verr):
		writeError(w, http.StatusBadRequest, verr.Msg)
		return
	case errors.Is(err, payments.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, payments.ErrNotAuthorized):
		writeError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, payments.ErrKeyReuse):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		ri.errMsg = err.Error()
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	ri.replayed = replayed
	ri.status = p.Status
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) getPayment(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid payment id")
		return
	}
	p, err := s.Svc.Get(r.Context(), id)
	switch {
	case errors.Is(err, payments.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case err != nil:
		info(r).errMsg = err.Error()
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		info(r).paymentID = p.ID.String()
		writeJSON(w, http.StatusOK, p)
	}
}

func (s *Server) auditKeys(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Keys []string `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || len(body.Keys) == 0 || len(body.Keys) > 2000 {
		writeError(w, http.StatusBadRequest, `body must be {"keys": [...]} with 1-2000 keys`)
		return
	}
	counts, err := s.Svc.AuditKeys(r.Context(), body.Keys)
	if err != nil {
		info(r).errMsg = err.Error()
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"counts": counts})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.Svc.Pool.Ping(ctx); err != nil {
		http.Error(w, "database: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	_, _ = io.WriteString(w, "ready\n")
}

func (s *Server) statusPage(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	recent, err := s.Svc.Recent(ctx, 20)
	if err != nil {
		info(r).errMsg = err.Error()
		http.Error(w, "database unavailable", http.StatusInternalServerError)
		return
	}
	balances, err := s.Svc.Balances(ctx, 15)
	if err != nil {
		info(r).errMsg = err.Error()
		http.Error(w, "database unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	err = s.page.Execute(w, map[string]any{
		"Banner": Banner, "Version": s.Version, "Pod": s.Pod, "Now": time.Now(),
		"Payments": recent, "Balances": balances,
	})
	if err != nil {
		s.Log.Error("render status page", "err", err)
	}
}

// Rupees formats paise as a rupee string, e.g. 123456 -> "₹1,234.56".
func Rupees(minor int64) string {
	sign := ""
	if minor < 0 {
		sign, minor = "-", -minor
	}
	whole, frac := minor/100, minor%100
	s := fmt.Sprint(whole)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return fmt.Sprintf("%s₹%s.%02d", sign, s, frac)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
