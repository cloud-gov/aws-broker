package main

import (
	"errors"
	"os"
)

// smtpConfig holds SMTP settings, loaded from env (cmd/tasks pins the root
// module externally, so new config.Settings fields aren't available here).
type smtpConfig struct {
	From     string
	Host     string
	Port     string
	User     string
	Password string
}

// ErrSMTPNotConfigured indicates no SMTP_* environment variables were set at
// all, which some environments (e.g. staging, production) do intentionally:
// customer notification email isn't wired up there yet. Callers should skip
// the notify step on this error rather than failing the whole task run.
var ErrSMTPNotConfigured = errors.New("SMTP is not configured in this environment")

// loadSMTPConfig reads SMTP_FROM/HOST/PORT/USER/PASSWORD.
//
// If none of the five variables are set, it returns ErrSMTPNotConfigured so
// callers can skip email notifications in environments that don't configure
// SMTP at all. If only some are set, that's treated as a misconfiguration
// (not an intentional opt-out) and returns a normal "variable is required"
// error so it fails loudly instead of silently sending with missing fields.
func loadSMTPConfig() (smtpConfig, error) {
	var cfg smtpConfig

	from, fromOK := os.LookupEnv("SMTP_FROM")
	host, hostOK := os.LookupEnv("SMTP_HOST")
	port, portOK := os.LookupEnv("SMTP_PORT")
	user, userOK := os.LookupEnv("SMTP_USER")
	password, passwordOK := os.LookupEnv("SMTP_PASSWORD")

	if !fromOK && !hostOK && !portOK && !userOK && !passwordOK {
		return cfg, ErrSMTPNotConfigured
	}

	if !fromOK {
		return cfg, errors.New("SMTP_FROM environment variable is required")
	}
	cfg.From = from

	if !hostOK {
		return cfg, errors.New("SMTP_HOST environment variable is required")
	}
	cfg.Host = host

	if !portOK {
		return cfg, errors.New("SMTP_PORT environment variable is required")
	}
	cfg.Port = port

	if !userOK {
		return cfg, errors.New("SMTP_USER environment variable is required")
	}
	cfg.User = user

	if !passwordOK {
		return cfg, errors.New("SMTP_PASSWORD environment variable is required")
	}
	cfg.Password = password

	return cfg, nil
}
