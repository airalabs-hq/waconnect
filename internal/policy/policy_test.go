package policy_test

import (
	"context"
	"testing"

	"github.com/airalabs-hq/waconnect/internal/policy"
	"github.com/airalabs-hq/waconnect/internal/store"
)

func TestRedactSensitiveText(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Your HDFC OTP is 482910. Do not share.", "Your HDFC OTP is [REDACTED_OTP]. Do not share."},
		{"Google verification code: G-991234", "Google verification code: [REDACTED_OTP]"},
		{"Your 2FA login code is 7741", "Your 2FA login code is [REDACTED_OTP]"},
		{"Let's meet at 1430 near Indiranagar for coffee", "Let's meet at 1430 near Indiranagar for coffee"},
		{"Invoice #202612 totals Rs 4500", "Invoice #202612 totals Rs 4500"},
	}
	for _, tc := range cases {
		if got := policy.RedactSensitiveText(tc.in); got != tc.want {
			t.Errorf("RedactSensitiveText(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFirewallAndAllowlist(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_ = st.UpsertChat(ctx, store.Chat{JID: "911111111111@s.whatsapp.net", Name: "Mom"})
	_ = st.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true)
	_ = st.UpsertChat(ctx, store.Chat{JID: "912222222222@s.whatsapp.net", Name: "Work Partner"})
	_ = st.UpsertLIDMapping(ctx, "99999999@lid", "911111111111@s.whatsapp.net")

	ag, _, err := st.CreateOrRotateAgent(ctx, "cursor", "cursor", store.AgentModeReadSend)
	if err != nil {
		t.Fatal(err)
	}
	pol := policy.New(st)

	// Globally blocked chat must be rejected even if referenced by @lid.
	if err := pol.CanAccessChat(ctx, ag, "99999999@lid"); err == nil {
		t.Fatal("expected blocked chat accessed via @lid to be denied")
	}

	// Non-blocked chat allowed when allowlist is empty.
	if err := pol.CanAccessChat(ctx, ag, "912222222222@s.whatsapp.net"); err != nil {
		t.Fatalf("expected non-blocked chat to be allowed, got: %v", err)
	}

	// Per-agent allowlist restricts to only listed JIDs/phones.
	allow := []string{"913333333333"}
	ag, err = st.UpdateAgentPolicy(ctx, ag.ID, store.AgentPolicyPatch{Allowlist: &allow})
	if err != nil {
		t.Fatal(err)
	}
	if err := pol.CanAccessChat(ctx, ag, "912222222222@s.whatsapp.net"); err == nil {
		t.Fatal("expected chat outside allowlist to be denied")
	}
	if err := pol.CanAccessChat(ctx, ag, "913333333333@s.whatsapp.net"); err != nil {
		t.Fatalf("expected allowlisted phone to be allowed, got: %v", err)
	}
}
