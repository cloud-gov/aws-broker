package mailer

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/mail"
	"net/smtp"
	"strings"
)

// Config holds SMTP settings for notification emails. Local to cmd/tasks
// (not config.Settings) since cmd/tasks pins the root module externally.
type Config struct {
	// From becomes "no-reply@<From>" in the From header.
	From     string
	Host     string
	Port     string
	User     string
	Password string
}

// Mailer sends plain-text emails via net/smtp (no third-party dependency).
type Mailer interface {
	SendEmail(to []string, subject string, body string) error
}

type smtpMailer struct {
	config Config
}

// New returns a TLS-only SMTP Mailer.
func New(config Config) Mailer {
	return &smtpMailer{config: config}
}

// buildMessage renders a minimal plain-text RFC 5322 message. Addresses are
// validated via net/mail to avoid header injection.
func buildMessage(from string, to []string, subject string, body string) (string, error) {
	fromAddr, err := mail.ParseAddress(from)
	if err != nil {
		return "", fmt.Errorf("invalid From address %q: %w", from, err)
	}

	var toAddrs []string
	for _, addr := range to {
		parsed, err := mail.ParseAddress(addr)
		if err != nil {
			return "", fmt.Errorf("invalid To address %q: %w", addr, err)
		}
		toAddrs = append(toAddrs, parsed.String())
	}

	var b strings.Builder
	b.WriteString(fmt.Sprintf("From: %s\r\n", fromAddr.String()))
	b.WriteString(fmt.Sprintf("To: %s\r\n", strings.Join(toAddrs, ", ")))
	b.WriteString(fmt.Sprintf("Subject: %s\r\n", subject))
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: text/plain; charset=\"UTF-8\"\r\n")
	b.WriteString("\r\n")
	b.WriteString(body)

	return b.String(), nil
}

// SendEmail sends one email to all of to, over TLS only.
func (m *smtpMailer) SendEmail(to []string, subject string, body string) error {
	if len(to) == 0 {
		return nil
	}

	from := fmt.Sprintf("no-reply@%s", m.config.From)
	message, err := buildMessage(from, to, subject, body)
	if err != nil {
		return err
	}

	addr := net.JoinHostPort(m.config.Host, m.config.Port)

	tlsConfig := &tls.Config{ServerName: m.config.Host, MinVersion: tls.VersionTLS12}
	conn, err := tls.Dial("tcp", addr, tlsConfig)
	if err != nil {
		return fmt.Errorf("could not establish TLS connection to %s: %w", addr, err)
	}
	defer conn.Close()

	client, err := smtp.NewClient(conn, m.config.Host)
	if err != nil {
		return fmt.Errorf("could not create SMTP client: %w", err)
	}
	defer client.Close()

	if m.config.User != "" {
		auth := smtp.PlainAuth("", m.config.User, m.config.Password, m.config.Host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("SMTP auth failed: %w", err)
		}
	}

	if err := client.Mail(from); err != nil {
		return fmt.Errorf("SMTP MAIL FROM failed: %w", err)
	}
	for _, addr := range to {
		if err := client.Rcpt(addr); err != nil {
			return fmt.Errorf("SMTP RCPT TO %s failed: %w", addr, err)
		}
	}

	writer, err := client.Data()
	if err != nil {
		return fmt.Errorf("SMTP DATA failed: %w", err)
	}
	if _, err := writer.Write([]byte(message)); err != nil {
		return fmt.Errorf("could not write message body: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("could not finalize message: %w", err)
	}

	return client.Quit()
}
