package model

import "testing"

// Workflow: a notification is only queued when channel + recipient agree,
// so bad input fails fast at the API instead of inside a worker retry loop.
func TestValidate(t *testing.T) {
	cases := []struct {
		name string
		n    Notification
		ok   bool
	}{
		{"webhook ok", Notification{Channel: ChannelWebhook, Recipient: "https://example.com/hook", Body: "hi"}, true},
		{"webhook bad url", Notification{Channel: ChannelWebhook, Recipient: "not-a-url", Body: "hi"}, false},
		{"email ok", Notification{Channel: ChannelEmail, Recipient: "a@example.com", Body: "hi"}, true},
		{"email bad", Notification{Channel: ChannelEmail, Recipient: "nope", Body: "hi"}, false},
		{"sms ok", Notification{Channel: ChannelSMS, Recipient: "+8801712345678", Body: "hi"}, true},
		{"sms letters", Notification{Channel: ChannelSMS, Recipient: "+88017abc", Body: "hi"}, false},
		{"empty body", Notification{Channel: ChannelEmail, Recipient: "a@example.com"}, false},
		{"unknown channel", Notification{Channel: "push", Recipient: "x", Body: "hi"}, false},
		{"too many attempts", Notification{Channel: ChannelSMS, Recipient: "01712345678", Body: "hi", MaxAttempts: 99}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.n.Validate()
			if c.ok && err != nil {
				t.Fatalf("want ok, got %v", err)
			}
			if !c.ok && err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}
}

func TestRender(t *testing.T) {
	got := Render("Hi {{name}}, order {{id}} ({{missing}})", map[string]string{"name": "Aziz", "id": "A-1"})
	want := "Hi Aziz, order A-1 ({{missing}})"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

// A variable value containing {{...}} must be inserted literally, never
// re-substituted with another variable (template injection), and the
// result must not depend on map iteration order.
func TestRenderNoResubstitution(t *testing.T) {
	got := Render("Hi {{ name }}, code {{code}}", map[string]string{
		"name": "{{code}}", "code": "SECRET",
	})
	if got != "Hi {{code}}, code SECRET" {
		t.Fatalf("got %q", got)
	}
}

func TestValidateSecurityCases(t *testing.T) {
	cases := []Notification{
		// SMTP header injection through the subject.
		{Channel: ChannelEmail, Recipient: "a@example.com", Subject: "Hi\r\nBcc: victim@example.com", Body: "x"},
		// Display-name form breaks the SMTP envelope; bare address only.
		{Channel: ChannelEmail, Recipient: "Bob <a@example.com>", Body: "x"},
		// Credentials embedded in a webhook URL.
		{Channel: ChannelWebhook, Recipient: "https://user:pass@example.com/hook", Body: "x"},
	}
	for i, n := range cases {
		if err := n.Validate(); err == nil {
			t.Fatalf("case %d: want validation error", i)
		}
	}
}

func TestValidateBounds(t *testing.T) {
	base := Notification{Channel: ChannelWebhook, Recipient: "https://example.com/hook", Body: "hi"}
	cases := []Notification{
		{Channel: base.Channel, Recipient: base.Recipient, Body: "hi", Priority: 101},
		{Channel: base.Channel, Recipient: base.Recipient, Body: "hi", WebhookSecret: string(make([]byte, 513))},
		{Channel: base.Channel, Recipient: base.Recipient, Body: "hi",
			Metadata: map[string]string{"k": string(make([]byte, 1001))}},
	}
	for i, n := range cases {
		if err := n.Validate(); err == nil {
			t.Fatalf("case %d: want validation error", i)
		}
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("base must stay valid: %v", err)
	}
	if Status("bogus").Valid() || !StatusPending.Valid() {
		t.Fatal("Status.Valid mismatch")
	}
}
