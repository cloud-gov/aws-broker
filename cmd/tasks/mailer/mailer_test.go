package mailer

import (
	"strings"
	"testing"
)

func TestBuildMessage(t *testing.T) {
	testCases := map[string]struct {
		from      string
		to        []string
		subject   string
		body      string
		expectErr bool
	}{
		"valid addresses render a well-formed message": {
			from:    "no-reply@cloud.gov",
			to:      []string{"a@example.com", "b@example.com"},
			subject: "Test subject",
			body:    "Hello world",
		},
		"invalid from address is rejected": {
			from:      "not-an-email",
			to:        []string{"a@example.com"},
			subject:   "x",
			body:      "y",
			expectErr: true,
		},
		"invalid to address is rejected": {
			from:      "no-reply@cloud.gov",
			to:        []string{"not-an-email"},
			subject:   "x",
			body:      "y",
			expectErr: true,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			msg, err := buildMessage(test.from, test.to, test.subject, test.body)
			if err != nil && !test.expectErr {
				t.Fatal(err)
			}
			if err == nil && test.expectErr {
				t.Fatal("expected error, got nil")
			}
			if test.expectErr {
				return
			}
			if !strings.Contains(msg, "Subject: "+test.subject) {
				t.Errorf("expected message to contain subject, got: %s", msg)
			}
			if !strings.Contains(msg, test.body) {
				t.Errorf("expected message to contain body, got: %s", msg)
			}
			for _, addr := range test.to {
				if !strings.Contains(msg, addr) {
					t.Errorf("expected message to contain recipient %s, got: %s", addr, msg)
				}
			}
		})
	}
}

func TestSendEmailNoRecipientsIsNoOp(t *testing.T) {
	m := New(Config{From: "cloud.gov", Host: "smtp.example.com", Port: "587"})
	if err := m.SendEmail(nil, "subject", "body"); err != nil {
		t.Fatalf("expected no-op for empty recipients, got error: %s", err)
	}
}
