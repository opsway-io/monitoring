package email

import (
	"os"
	"strconv"
	"strings"

	"github.com/sirupsen/logrus"
)

// NewSenderFromEnv initializes a production email sender from environment variables.
// Prefers SendGrid when SENDGRID_API_KEY is set, then SMTP when SMTP_HOST is set,
// and only falls back to ConsoleSender with a warning in local development.
func NewSenderFromEnv(logger *logrus.Entry) Sender {
	senderName := strings.TrimSpace(os.Getenv("EMAIL_SENDER_NAME"))
	if senderName == "" {
		senderName = "opsway"
	}
	senderEmail := strings.TrimSpace(os.Getenv("EMAIL_SENDER_EMAIL"))
	if senderEmail == "" {
		senderEmail = "no-reply@opsway.eu"
	}

	if sgKey := strings.TrimSpace(os.Getenv("SENDGRID_API_KEY")); sgKey != "" {
		return NewSendgridSender(Config{
			SenderName:     senderName,
			SenderEmail:    senderEmail,
			SendgridAPIKey: sgKey,
		})
	}

	if smtpHost := strings.TrimSpace(os.Getenv("SMTP_HOST")); smtpHost != "" {
		port := 587
		if rawPort := strings.TrimSpace(os.Getenv("SMTP_PORT")); rawPort != "" {
			if p, err := strconv.Atoi(rawPort); err == nil && p > 0 {
				port = p
			}
		}
		return NewSMTPSender(Config{
			SenderName:   senderName,
			SenderEmail:  senderEmail,
			SMTPHost:     smtpHost,
			SMTPPort:     port,
			SMTPUsername: strings.TrimSpace(os.Getenv("SMTP_USERNAME")),
			SMTPPassword: strings.TrimSpace(os.Getenv("SMTP_PASSWORD")),
		})
	}

	if logger != nil {
		logger.Warn("neither SENDGRID_API_KEY nor SMTP_HOST is set; falling back to ConsoleSender")
	}
	return NewConsoleSender()
}
