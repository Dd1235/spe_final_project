// Package logging builds the JSON logger every service uses. The field names are the contract
// with Logstash and the Kibana dashboard, so change them in both places or not at all.
package logging

import (
	"io"
	"log/slog"
	"os"
)

// New returns a JSON logger that stamps service, app_version and pod on every line.
func New(service, version, pod string) *slog.Logger {
	return NewTo(os.Stdout, service, version, pod)
}

// NewTo is New with an explicit writer (tests).
func NewTo(w io.Writer, service, version, pod string) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				a.Key = "ts"
			}
			return a
		},
	})
	return slog.New(h).With("service", service, "app_version", version, "pod", pod)
}

// NewUnversioned is New without the app_version attribute, for lines that describe some other
// version (the reconciler reports invariants per app_version of the code that wrote the data).
func NewUnversioned(service, pod string) *slog.Logger {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				a.Key = "ts"
			}
			return a
		},
	})
	return slog.New(h).With("service", service, "pod", pod)
}
