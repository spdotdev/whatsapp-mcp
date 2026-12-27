package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// A named account: one bridge process that belongs to exactly one phone number.
//
// Set WA_ACCOUNT_NUMBER to switch it on. Without it the bridge behaves as it
// always did (the QR code is printed in the terminal and the API starts after
// linking). With it:
//   - the API starts first and answers who it is (GET /api/account);
//   - linking starts on request (POST /api/pairing/start) and the current QR
//     code is read from GET /api/pairing, so no terminal is needed;
//   - a phone with another number is refused before it is linked;
//   - every answer carries the number in X-WA-Number, and a caller that names
//     the number it expects (X-Expected-Number) is refused on a difference;
//   - nothing is sent while no phone is linked.

const (
	headerNumber         = "X-WA-Number"
	headerExpectedNumber = "X-Expected-Number"

	exitLoggedOut = 3 // not 0, so systemd starts the bridge again, ready to be linked
)

type accountConfig struct {
	Label      string // "work"
	Number     string // digits only, country code first
	DeviceName string // what the phone shows under Linked devices
}

func digitsOnly(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, s)
}

// accountConfigFromEnv returns nil when this bridge is not a named account.
func accountConfigFromEnv() (*accountConfig, error) {
	raw := os.Getenv("WA_ACCOUNT_NUMBER")
	if raw == "" {
		return nil, nil
	}
	cfg := &accountConfig{Label: os.Getenv("WA_ACCOUNT_LABEL"), Number: digitsOnly(raw), DeviceName: os.Getenv("WA_DEVICE_NAME")}
	if len(cfg.Number) < 8 {
		return nil, errors.New("WA_ACCOUNT_NUMBER must be a full phone number with country code")
	}
	if cfg.Label == "" {
		return nil, errors.New("WA_ACCOUNT_LABEL is required with WA_ACCOUNT_NUMBER")
	}
	return cfg, nil
}

// useDeviceName sets the name under Linked devices and asks the phone for as
// much history as it is willing to give, because linking happens only once.
func (c *accountConfig) useDeviceName() {
	if c.DeviceName != "" {
		store.DeviceProps.Os = proto.String(c.DeviceName)
		store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
	}
	store.DeviceProps.RequireFullSync = proto.Bool(true)
}

type accountProblem struct {
	Kind    string     `json:"kind"`
	Message string     `json:"message"`
	At      time.Time  `json:"at"`
	Until   *time.Time `json:"until,omitempty"`
}

type pairingStatus struct {
	State     string     `json:"state"` // idle, starting, code, linked, expired, refused, passkey, error
	Code      string     `json:"code,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Message   string     `json:"message,omitempty"`
}

type account struct {
	cfg         accountConfig
	client      *whatsmeow.Client
	log         waLog.Logger
	problemPath string
	exit        func(code int)

	// Replaced in tests; the real ones talk to WhatsApp.
	linkedNumber func() string
	connected    func() bool
	openPairing  func(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error)
	reconnect    func() error

	mu      sync.Mutex
	pairing pairingStatus
	busy    bool
	problem *accountProblem
}

func newAccount(cfg accountConfig, client *whatsmeow.Client, storeDir string, log waLog.Logger) *account {
	a := &account{
		cfg: cfg, client: client, log: log,
		problemPath: filepath.Join(storeDir, "account-problem.json"),
		exit:        os.Exit,
		pairing:     pairingStatus{State: "idle"},
	}
	a.linkedNumber = func() string {
		if id := client.Store.ID; id != nil {
			return id.User
		}
		return ""
	}
	a.connected = func() bool { return client.IsConnected() && client.IsLoggedIn() }
	a.reconnect = client.Connect
	a.openPairing = func(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error) {
		client.Disconnect() // a refused or expired attempt can leave a socket open
		ch, err := client.GetQRChannel(ctx)
		if err != nil {
			return nil, err
		}
		if err := client.Connect(); err != nil {
			return nil, err
		}
		return ch, nil
	}
	if raw, err := os.ReadFile(a.problemPath); err == nil {
		var p accountProblem
		if json.Unmarshal(raw, &p) == nil && p.Kind != "" {
			a.problem = &p
		}
	}
	return a
}

// allowPairing is asked after the scan and before the phone is linked.
func (a *account) allowPairing(jid types.JID, _, _ string) bool {
	if jid.User == a.cfg.Number {
		return true
	}
	a.log.Warnf("Refused to link: the scanned phone is not the %s number", a.cfg.Label)
	a.setPairing(pairingStatus{State: "refused", Message: fmt.Sprintf(
		"This code was scanned with +%s. This connection only accepts +%s, so nothing was linked.", jid.User, a.cfg.Number)})
	return false
}

func (a *account) setPairing(p pairingStatus) {
	a.mu.Lock()
	a.pairing = p
	a.mu.Unlock()
}

func (a *account) setProblem(p *accountProblem) {
	a.mu.Lock()
	a.problem = p
	a.mu.Unlock()
	if p == nil {
		if err := os.Remove(a.problemPath); err != nil && !os.IsNotExist(err) {
			a.log.Warnf("Could not clear the stored problem: %v", err)
		}
		return
	}
	a.log.Warnf("Account %s: %s: %s", a.cfg.Label, p.Kind, p.Message)
	raw, err := json.Marshal(p)
	if err == nil {
		err = os.WriteFile(a.problemPath, raw, 0o600)
	}
	if err != nil {
		a.log.Warnf("Could not store the problem: %v", err)
	}
}

// handleEvent keeps the state of the link up to date.
func (a *account) handleEvent(evt interface{}) {
	now := time.Now().UTC()
	switch v := evt.(type) {
	case *events.Connected:
		a.setProblem(nil)
	case *events.LoggedOut:
		a.setProblem(&accountProblem{Kind: "logged_out", At: now,
			Message: fmt.Sprintf("WhatsApp ended the link (%s). The phone has to be linked again.", v.Reason)})
		// whatsmeow deletes the session next to this event. Wait for that, because a
		// fresh process that still finds it would connect and be logged out again.
		for i := 0; i < 50 && a.linkedNumber() != ""; i++ {
			time.Sleep(100 * time.Millisecond)
		}
		a.exit(exitLoggedOut)
	case *events.TemporaryBan:
		until := now.Add(v.Expire)
		a.setProblem(&accountProblem{Kind: "temporary_ban", At: now, Until: &until,
			Message: fmt.Sprintf("WhatsApp blocked this number for a while: %s", v.Code)})
		if v.Expire > 0 {
			time.AfterFunc(v.Expire+time.Minute, func() {
				if err := a.reconnect(); err != nil {
					a.log.Warnf("Reconnect after the block failed: %v", err)
				}
			})
		}
	case *events.StreamReplaced:
		a.setProblem(&accountProblem{Kind: "stream_replaced", At: now,
			Message: "Another program connected with the same link, so WhatsApp closed this connection."})
	case *events.ClientOutdated:
		a.setProblem(&accountProblem{Kind: "client_outdated", At: now,
			Message: "WhatsApp refuses this version of the bridge. It needs an update."})
	case *events.ConnectFailure:
		a.setProblem(&accountProblem{Kind: "connect_failure", At: now,
			Message: fmt.Sprintf("WhatsApp refused the connection: %s", v.Reason)})
	}
}

// start connects when a phone is linked already.
func (a *account) start() error {
	switch linked := a.linkedNumber(); linked {
	case "":
		a.log.Infof("Account %s is not linked yet", a.cfg.Label)
		return nil
	case a.cfg.Number:
		return a.reconnect()
	default:
		a.setProblem(&accountProblem{Kind: "wrong_number", At: time.Now().UTC(),
			Message: fmt.Sprintf("The stored link belongs to +%s, not to +%s. Not connected.", linked, a.cfg.Number)})
		return nil
	}
}

var errAlreadyLinked = errors.New("already linked")

func (a *account) startPairing() error {
	if a.linkedNumber() != "" {
		return errAlreadyLinked
	}
	a.mu.Lock()
	if a.busy {
		a.mu.Unlock()
		return nil // the running attempt keeps handing out codes
	}
	a.busy = true
	a.pairing = pairingStatus{State: "starting"}
	a.mu.Unlock()

	ch, err := a.openPairing(context.Background())
	if err != nil {
		a.mu.Lock()
		a.busy = false
		a.pairing = pairingStatus{State: "error", Message: err.Error()}
		a.mu.Unlock()
		return err
	}
	go a.followPairing(ch)
	return nil
}

// pairingLimit frees a stuck attempt; WhatsApp itself stops after about 160 seconds.
var pairingLimit = 6 * time.Minute

func (a *account) followPairing(ch <-chan whatsmeow.QRChannelItem) {
	limit := time.NewTimer(pairingLimit)
	defer limit.Stop()
follow:
	for {
		var item whatsmeow.QRChannelItem
		var open bool
		select {
		case item, open = <-ch:
			if !open {
				break follow
			}
		case <-limit.C:
			break follow
		}
		a.mu.Lock()
		switch {
		case item.Event == whatsmeow.QRChannelSuccess.Event:
			a.pairing = pairingStatus{State: "linked"}
		case a.pairing.State == "refused" || a.pairing.State == "passkey":
			// keep the reason that explains why the attempt ended, also when a next code comes
		case item.Event == whatsmeow.QRChannelEventCode:
			expires := time.Now().UTC().Add(item.Timeout)
			a.pairing = pairingStatus{State: "code", Code: item.Code, ExpiresAt: &expires}
		case item.Event == whatsmeow.QRChannelEventPasskeyRequest:
			a.pairing = pairingStatus{State: "passkey",
				Message: "WhatsApp asks for the passkey of this account before it links a device. This page cannot answer that."}
		case item.Event == whatsmeow.QRChannelTimeout.Event:
			a.pairing = pairingStatus{State: "expired", Message: "No phone scanned the code in time."}
		case item.Event == whatsmeow.QRChannelEventError && item.Error != nil:
			a.pairing = pairingStatus{State: "error", Message: item.Error.Error()}
		default:
			a.pairing = pairingStatus{State: "error", Message: "WhatsApp stopped the linking: " + item.Event}
		}
		a.mu.Unlock()
	}
	a.mu.Lock()
	a.busy = false
	if a.pairing.State == "code" || a.pairing.State == "starting" {
		a.pairing = pairingStatus{State: "expired", Message: "No phone scanned the code in time."}
	}
	a.mu.Unlock()
}

type accountAnswer struct {
	Label     string          `json:"label"`
	Number    string          `json:"number"`
	Linked    bool            `json:"linked"`
	Connected bool            `json:"connected"`
	Problem   *accountProblem `json:"problem"`
}

func (a *account) status() accountAnswer {
	linked := a.linkedNumber() == a.cfg.Number
	a.mu.Lock()
	defer a.mu.Unlock()
	return accountAnswer{Label: a.cfg.Label, Number: a.cfg.Number, Linked: linked, Connected: linked && a.connected(), Problem: a.problem}
}

func answerJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// handler puts the account in front of the ordinary API.
func (a *account) handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerNumber, a.cfg.Number)
		if want := r.Header.Get(headerExpectedNumber); want != "" && digitsOnly(want) != a.cfg.Number {
			answerJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf(
				"This connection belongs to +%s, not to +%s. Nothing was done.", a.cfg.Number, digitsOnly(want))})
			return
		}

		switch r.URL.Path {
		case "/api/account":
			if r.Method != http.MethodGet {
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
				return
			}
			answerJSON(w, http.StatusOK, a.status())
			return
		case "/api/pairing":
			if r.Method != http.MethodGet {
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
				return
			}
			a.mu.Lock()
			p := a.pairing
			a.mu.Unlock()
			answerJSON(w, http.StatusOK, p)
			return
		case "/api/pairing/start":
			if r.Method != http.MethodPost {
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
				return
			}
			switch err := a.startPairing(); {
			case errors.Is(err, errAlreadyLinked):
				answerJSON(w, http.StatusConflict, map[string]string{"error": "A phone is already linked."})
			case err != nil:
				answerJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			default:
				answerJSON(w, http.StatusAccepted, map[string]string{"state": "starting"})
			}
			return
		}

		// Everything that acts on WhatsApp needs the right linked phone. What is
		// stored here stays readable, also after a logout.
		if r.Method != http.MethodGet && a.linkedNumber() != a.cfg.Number {
			answerJSON(w, http.StatusServiceUnavailable, map[string]string{"error": fmt.Sprintf(
				"No phone is linked for +%s. Nothing was done.", a.cfg.Number)})
			return
		}
		next.ServeHTTP(w, r)
	})
}
