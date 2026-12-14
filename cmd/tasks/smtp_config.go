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

// loadSMTPConfig reads SMTP_FROM/HOST/PORT/USER/PASSWORD. All required.
func loadSMTPConfig() (smtpConfig, error) {
	var cfg smtpConfig

	from, ok := os.LookupEnv("SMTP_FROM")
	if !ok {
		return cfg, errors.New("SMTP_FROM environment variable is required")
	}
	cfg.From = from

	host, ok := os.LookupEnv("SMTP_HOST")
	if !ok {
		return cfg, errors.New("SMTP_HOST environment variable is required")
	}
	cfg.Host = host

	port, ok := os.LookupEnv("SMTP_PORT")
	if !ok {
		return cfg, errors.New("SMTP_PORT environment variable is required")
	}
	cfg.Port = port

	user, ok := os.LookupEnv("SMTP_USER")
	if !ok {
		return cfg, errors.New("SMTP_USER environment variable is required")
	}
	cfg.User = user

	password, ok := os.LookupEnv("SMTP_PASSWORD")
	if !ok {
		return cfg, errors.New("SMTP_PASSWORD environment variable is required")
	}
	cfg.Password = password

	return cfg, nil
}
