package journey

import (
	"errors"
	"fmt"
	"net/mail"
	"time"
)

// Alerts says whom to tell when a device stops (ADR 0034): a stop is sent
// once it has lasted After, never in the first QuietAfterStart after the
// journey service starts, and grouped by channel, state and the hop where
// readings stop.
type Alerts struct {
	After           time.Duration  `yaml:"after"`
	QuietAfterStart time.Duration  `yaml:"quiet_after_start"`
	Send            []AlertChannel `yaml:"send"`
}

// AlertChannel is one place alerts go. Secrets (webhook URLs, the SMTP
// password) come only from the environment variable it names.
type AlertChannel struct {
	Kind    string   `yaml:"kind"`     // webhook, slack, teams or email
	URLEnv  string   `yaml:"url_env"`  // webhook, slack, teams: the variable holding the URL
	To      []string `yaml:"to"`       // email: the addresses
	From    string   `yaml:"from"`     // email: the sender
	SMTPEnv string   `yaml:"smtp_env"` // email: the variable holding smtp://user:password@host:port
}

// Defaults for Alerts.
const (
	DefaultAlertAfter = 5 * time.Minute
	DefaultAlertQuiet = 10 * time.Minute
)

func (a *Alerts) check() error {
	if a == nil {
		return nil
	}
	if a.After == 0 {
		a.After = DefaultAlertAfter
	}
	if a.QuietAfterStart == 0 {
		a.QuietAfterStart = DefaultAlertQuiet
	}
	if a.After < 0 || a.QuietAfterStart < 0 {
		return errors.New("after and quiet_after_start must not be negative")
	}
	if len(a.Send) == 0 {
		return errors.New("send lists no channel")
	}
	for i, ch := range a.Send {
		where := fmt.Sprintf("send %d (%s)", i+1, ch.Kind)
		switch ch.Kind {
		case "webhook", "slack", "teams":
			if ch.URLEnv == "" {
				return fmt.Errorf("%s: url_env names the environment variable with the URL", where)
			}
			if len(ch.To) > 0 || ch.From != "" || ch.SMTPEnv != "" {
				return fmt.Errorf("%s: to, from and smtp_env are for email", where)
			}
		case "email":
			if len(ch.To) == 0 || ch.From == "" || ch.SMTPEnv == "" {
				return fmt.Errorf("%s: email needs to, from and smtp_env", where)
			}
			for _, addr := range append([]string{ch.From}, ch.To...) {
				if _, err := mail.ParseAddress(addr); err != nil {
					return fmt.Errorf("%s: %q is no e-mail address", where, addr)
				}
			}
			if ch.URLEnv != "" {
				return fmt.Errorf("%s: url_env is for webhook, slack and teams", where)
			}
		default:
			return fmt.Errorf("%s: kind must be webhook, slack, teams or email", where)
		}
	}
	return nil
}
