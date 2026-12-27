package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const testNumber = "31600000001"

type fakeLink struct {
	number     string
	reconnects int
	exits      []int
	ch         chan whatsmeow.QRChannelItem
	opened     int
}

func newTestAccount(t *testing.T, dir string) (*account, *fakeLink) {
	t.Helper()
	f := &fakeLink{ch: make(chan whatsmeow.QRChannelItem, 8)}
	a := newAccount(accountConfig{Label: "work", Number: testNumber}, &whatsmeow.Client{}, dir, waLog.Noop)
	a.linkedNumber = func() string { return f.number }
	a.connected = func() bool { return f.number != "" }
	a.reconnect = func() error { f.reconnects++; return nil }
	a.exit = func(code int) { f.exits = append(f.exits, code) }
	a.openPairing = func(context.Context) (<-chan whatsmeow.QRChannelItem, error) { f.opened++; return f.ch, nil }
	return a, f
}

func call(a *account, method, path, expected string) (*httptest.ResponseRecorder, bool) {
	reached := false
	h := a.handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached = true }))
	req := httptest.NewRequest(method, path, strings.NewReader("{}"))
	if expected != "" {
		req.Header.Set(headerExpectedNumber, expected)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec, reached
}

func waitState(t *testing.T, a *account, want string) pairingStatus {
	t.Helper()
	var p pairingStatus
	for i := 0; i < 200; i++ {
		rec, _ := call(a, "GET", "/api/pairing", "")
		p = pairingStatus{}
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		if p.State == want {
			return p
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("pairing state is %q, want %q", p.State, want)
	return p
}

func waitFree(t *testing.T, a *account) {
	t.Helper()
	for i := 0; i < 200; i++ {
		a.mu.Lock()
		busy := a.busy
		a.mu.Unlock()
		if !busy {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the attempt never ended")
}

func TestWithoutANumberTheBridgeIsNotANamedAccount(t *testing.T) {
	t.Setenv("WA_ACCOUNT_NUMBER", "")
	if cfg, err := accountConfigFromEnv(); cfg != nil || err != nil {
		t.Fatalf("got %v, %v", cfg, err)
	}
}

func TestBadAccountSettingsAreRefused(t *testing.T) {
	t.Setenv("WA_ACCOUNT_NUMBER", "0612")
	t.Setenv("WA_ACCOUNT_LABEL", "work")
	if _, err := accountConfigFromEnv(); err == nil {
		t.Fatal("a short number was accepted")
	}
	t.Setenv("WA_ACCOUNT_NUMBER", "+31 6 0000 0001")
	cfg, err := accountConfigFromEnv()
	if err != nil || cfg.Number != testNumber {
		t.Fatalf("got %v, %v", cfg, err)
	}
	t.Setenv("WA_ACCOUNT_LABEL", "")
	if _, err := accountConfigFromEnv(); err == nil {
		t.Fatal("a missing label was accepted")
	}
}

func TestNothingIsSentWhileNoPhoneIsLinkedButStoredMessagesStayReadable(t *testing.T) {
	a, f := newTestAccount(t, t.TempDir())
	for _, path := range []string{"/api/send", "/api/revoke", "/api/download", "/api/media/backfill"} {
		if rec, reached := call(a, "POST", path, ""); rec.Code != http.StatusServiceUnavailable || reached {
			t.Fatalf("%s: %d, reached %v", path, rec.Code, reached)
		}
	}
	if _, reached := call(a, "GET", "/api/messages", ""); !reached {
		t.Fatal("a read was refused")
	}
	f.number = testNumber
	if rec, reached := call(a, "POST", "/api/send", testNumber); !reached || rec.Header().Get(headerNumber) != testNumber {
		t.Fatal("a send on the linked number did not pass, or the answer does not name the number")
	}
}

func TestACallerThatExpectsAnotherNumberIsRefused(t *testing.T) {
	a, f := newTestAccount(t, t.TempDir())
	f.number = testNumber
	for _, m := range []string{"GET", "POST"} {
		if rec, reached := call(a, m, "/api/send", "31600000002"); rec.Code != http.StatusConflict || reached {
			t.Fatalf("%s: %d, reached %v", m, rec.Code, reached)
		}
	}
}

func TestAStoredLinkOfAnotherNumberIsNotConnected(t *testing.T) {
	a, f := newTestAccount(t, t.TempDir())
	f.number = "31600000002"
	if err := a.start(); err != nil || f.reconnects != 0 {
		t.Fatalf("%v, reconnects %d", err, f.reconnects)
	}
	if s := a.status(); s.Linked || s.Problem == nil || s.Problem.Kind != "wrong_number" {
		t.Fatalf("%+v", s)
	}
	if rec, reached := call(a, "POST", "/api/send", ""); rec.Code != http.StatusServiceUnavailable || reached {
		t.Fatal("a send went out on another number")
	}
}

func TestLinkingShowsTheCodeAndEndsLinked(t *testing.T) {
	a, f := newTestAccount(t, t.TempDir())
	if rec, _ := call(a, "POST", "/api/pairing/start", ""); rec.Code != http.StatusAccepted {
		t.Fatal(rec.Code)
	}
	f.ch <- whatsmeow.QRChannelItem{Event: "code", Code: "first", Timeout: time.Minute}
	if p := waitState(t, a, "code"); p.Code != "first" || p.ExpiresAt == nil {
		t.Fatalf("%+v", p)
	}
	call(a, "POST", "/api/pairing/start", "") // a second click joins the running attempt
	if f.opened != 1 {
		t.Fatalf("opened %d times", f.opened)
	}
	if !a.allowPairing(types.NewJID(testNumber, types.DefaultUserServer), "", "") {
		t.Fatal("the right phone was refused")
	}
	f.number = testNumber
	f.ch <- whatsmeow.QRChannelSuccess
	close(f.ch)
	if p := waitState(t, a, "linked"); p.Code != "" {
		t.Fatal("the used code is still shown")
	}
	waitFree(t, a)
	if rec, _ := call(a, "POST", "/api/pairing/start", ""); rec.Code != http.StatusConflict {
		t.Fatal(rec.Code)
	}
}

func TestAnotherPhoneIsRefusedAndTheReasonStays(t *testing.T) {
	a, f := newTestAccount(t, t.TempDir())
	_ = a.startPairing()
	if a.allowPairing(types.NewJID("31600000002", types.DefaultUserServer), "", "") {
		t.Fatal("another phone was accepted")
	}
	f.ch <- whatsmeow.QRChannelItem{Event: "error", Error: whatsmeow.ErrPairRejectedLocally}
	close(f.ch)
	waitFree(t, a)
	if p := waitState(t, a, "refused"); !strings.Contains(p.Message, "31600000002") {
		t.Fatal(p.Message)
	}
	f.ch = make(chan whatsmeow.QRChannelItem, 1)
	f.ch <- whatsmeow.QRChannelItem{Event: "code", Code: "again", Timeout: time.Minute}
	_ = a.startPairing()
	waitState(t, a, "code")
}

func TestExpiredPasskeyFailedAndStuckAttemptsSayWhatHappened(t *testing.T) {
	for want, items := range map[string][]whatsmeow.QRChannelItem{
		"expired": {{Event: "code", Code: "c", Timeout: time.Second}, whatsmeow.QRChannelTimeout},
		"passkey": {{Event: "passkey-request"}, {Event: "code", Code: "c"}, whatsmeow.QRChannelTimeout},
		"error":   {whatsmeow.QRChannelClientOutdated},
	} {
		a, f := newTestAccount(t, t.TempDir())
		for _, i := range items {
			f.ch <- i
		}
		close(f.ch)
		_ = a.startPairing()
		waitFree(t, a)
		if p := waitState(t, a, want); p.Message == "" || p.Code != "" {
			t.Fatalf("%s: %+v", want, p)
		}
	}

	defer func(d time.Duration) { pairingLimit = d }(pairingLimit)
	pairingLimit = 10 * time.Millisecond
	a, _ := newTestAccount(t, t.TempDir())
	_ = a.startPairing()
	waitFree(t, a)
	waitState(t, a, "expired")

	a.openPairing = func(context.Context) (<-chan whatsmeow.QRChannelItem, error) { return nil, errors.New("no network") }
	if rec, _ := call(a, "POST", "/api/pairing/start", ""); rec.Code != http.StatusBadGateway {
		t.Fatal(rec.Code)
	}
	waitState(t, a, "error")
	waitFree(t, a)
}

func TestALogoutIsRememberedAfterTheRestartAndClearedByAConnection(t *testing.T) {
	dir := t.TempDir()
	a, f := newTestAccount(t, dir)
	a.handleEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	if len(f.exits) != 1 || f.exits[0] == 0 {
		t.Fatalf("exits %v", f.exits)
	}
	again, _ := newTestAccount(t, dir)
	if s := again.status(); s.Problem == nil || s.Problem.Kind != "logged_out" {
		t.Fatalf("%+v", s)
	}
	again.handleEvent(&events.Connected{})
	if s := again.status(); s.Problem != nil {
		t.Fatalf("%+v", s)
	}
	if _, err := os.Stat(filepath.Join(dir, "account-problem.json")); !os.IsNotExist(err) {
		t.Fatal("the problem file is still there")
	}
}

func TestABlockByWhatsAppIsReportedWithItsEnd(t *testing.T) {
	a, _ := newTestAccount(t, t.TempDir())
	a.handleEvent(&events.TemporaryBan{Code: events.TempBanSentToTooManyPeople, Expire: time.Hour})
	if s := a.status(); s.Problem == nil || s.Problem.Kind != "temporary_ban" || s.Problem.Until == nil {
		t.Fatalf("%+v", s)
	}
}
