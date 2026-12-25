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
