package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/cbcutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	"google.golang.org/protobuf/proto"
)

var (
	testKey   = []byte("0123456789abcdef0123456789abcdef")
	testPlain = []byte("the picture itself")
)

// encryptForTest builds a file the way WhatsApp stores it on its servers.
func encryptForTest(t *testing.T, plain, key []byte, mt whatsmeow.MediaType) []byte {
	t.Helper()
	keys := hkdfutil.SHA256(key, nil, []byte(mt), 112)
	iv, cipherKey, macKey := keys[:16], keys[16:48], keys[48:80]
	ct, err := cbcutil.Encrypt(cipherKey, iv, plain)
	if err != nil {
		t.Fatal(err)
	}
	h := hmac.New(sha256.New, macKey)
	h.Write(iv)
	h.Write(ct)
	return append(ct, h.Sum(nil)[:10]...)
}

type fakeWA struct {
	downloads, raws, asks int
	downloadErr           error
	rawData               []byte
	rawErr                error
	ask                   func(row *mediaRow, t retryTarget) (*waMmsRetry.MediaRetryNotification, error)
	asked                 []retryTarget
}

func newTestArchiver(t *testing.T) (*mediaArchiver, *MessageStore, *fakeWA) {
	t.Helper()
	dir := t.TempDir()
	store, err := newMessageStoreAt(filepath.Join(dir, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	wa := &fakeWA{}
	a := &mediaArchiver{
		store:        store,
		root:         filepath.Join(dir, "store"),
		live:         make(chan mediaRef, 16),
		backfill:     make(chan mediaRef, 16),
		retryTimeout: time.Second,
	}
	a.download = func(ctx context.Context, p string, row *mediaRow, mt whatsmeow.MediaType) ([]byte, error) {
		wa.downloads++
		if wa.downloadErr != nil {
			return nil, wa.downloadErr
		}
		return testPlain, nil
	}
	a.rawDownload = func(ctx context.Context, p string, mt whatsmeow.MediaType) ([]byte, error) {
		wa.raws++
		return wa.rawData, wa.rawErr
	}
	a.plainGet = func(ctx context.Context, p string) ([]byte, error) { return nil, errors.New("no network in tests") }
	a.requestRetry = func(ctx context.Context, row *mediaRow, target retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		wa.asks++
		wa.asked = append(wa.asked, target)
		return wa.ask(row, target)
	}
	a.connected = func() bool { return true }
	a.targets = func(row *mediaRow) []retryTarget {
		chat, _ := types.ParseJID(row.ChatJID)
		return retryTargets(chat, types.JID{}, row.IsFromMe, row.Sender, row.SenderJID,
			types.NewJID("31600000000", types.DefaultUserServer), types.NewJID("999", types.HiddenUserServer))
	}
	return a, store, wa
}

func addMedia(t *testing.T, store *MessageStore, id, chat, mediaType, filename string, fromMe bool) {
	t.Helper()
	sum := sha256.Sum256(testPlain)
	if err := store.StoreChat(chat, "chat", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage(id, chat, "31611111111", "", time.Now(), fromMe, mediaType, filename,
		"https://mmg.whatsapp.net/v/t62/old.enc?ccb=1&oh=x&oe=y", testKey, sum[:], make([]byte, 32), uint64(len(testPlain))); err != nil {
		t.Fatal(err)
	}
}

func success(path string) (*waMmsRetry.MediaRetryNotification, error) {
	return &waMmsRetry.MediaRetryNotification{
		Result:     waMmsRetry.MediaRetryNotification_SUCCESS.Enum(),
		DirectPath: proto.String(path),
	}, nil
}

func stateOf(t *testing.T, store *MessageStore, id, chat string) *mediaRow {
	t.Helper()
	row, err := store.loadMediaRow(id, chat)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func TestNewFileIsStoredAndSecondFetchReadsTheStoredCopy(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "A1", "111@lid", "image", "image_A1.jpg", false)

	path, err := a.fetch(context.Background(), "A1", "111@lid", true)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(path)
	if string(got) != string(testPlain) {
		t.Fatalf("stored file = %q", got)
	}
	// WhatsApp now loses the file: the second fetch must not need it.
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith404
	path2, err := a.fetch(context.Background(), "A1", "111@lid", true)
	if err != nil || path2 != path {
		t.Fatalf("second fetch: %v %q", err, path2)
	}
	if wa.downloads != 1 || wa.asks != 0 {
		t.Fatalf("second fetch went to WhatsApp: downloads=%d asks=%d", wa.downloads, wa.asks)
	}
	if row := stateOf(t, store, "A1", "111@lid"); row.State != archStored || row.LocalPath == "" {
		t.Fatalf("row = %+v", row)
	}
}

func TestExpiredPrivateFileComesBackThroughThePhoneDespiteANewServerChecksum(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "P1", "279190909792258@lid", "image", "image_P1.jpg", true)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	// The re-upload is other bytes on the server than the first upload (its stored
	// server checksum is 32 zero bytes here), encrypted with the same key.
	wa.rawData = encryptForTest(t, testPlain, testKey, whatsmeow.MediaImage)
	wa.ask = func(*mediaRow, retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return success("/v/new.enc?x=1")
	}

	path, err := a.fetch(context.Background(), "P1", "279190909792258@lid", true)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != string(testPlain) {
		t.Fatalf("stored file = %q", got)
	}
	if row := stateOf(t, store, "P1", "279190909792258@lid"); row.DirectPath != "/v/new.enc?x=1" {
		t.Fatalf("new link not kept: %q", row.DirectPath)
	}
}

func TestReuploadThatIsNotTheSameFileIsRefused(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "P2", "1@lid", "image", "image_P2.jpg", true)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith410
	wa.rawData = encryptForTest(t, []byte("another picture"), testKey, whatsmeow.MediaImage)
	wa.ask = func(*mediaRow, retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return success("/v/new.enc?x=1")
	}
	if _, err := a.fetch(context.Background(), "P2", "1@lid", true); err == nil {
		t.Fatal("a different file was stored")
	}
	if row := stateOf(t, store, "P2", "1@lid"); row.LocalPath != "" || row.State != archPending {
		t.Fatalf("row = %+v", row)
	}
}

func TestGroupRetryNamesThePersonNotTheGroup(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "G1", "120363406575873687@g.us", "image", "image_G1.jpg", true)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	wa.rawData = encryptForTest(t, testPlain, testKey, whatsmeow.MediaImage)
	wa.ask = func(_ *mediaRow, target retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		if target.Sender.Server == types.HiddenUserServer { // this group names people by LID
			return success("/v/new.enc?x=1")
		}
		return nil, errPhoneNoAnswer
	}
	if _, err := a.fetch(context.Background(), "G1", "120363406575873687@g.us", true); err != nil {
		t.Fatal(err)
	}
	for _, target := range wa.asked {
		if target.Sender.Server == types.GroupServer || target.Sender.IsEmpty() {
			t.Fatalf("asked with sender %v", target.Sender)
		}
	}
	if len(wa.asked) != 2 || wa.asked[0].Sender.User != "31600000000" || wa.asked[1].Sender.User != "999" {
		t.Fatalf("asked = %+v", wa.asked)
	}
}

func TestRetryTargetsForSomeoneElseInAGroupTryBothAccountForms(t *testing.T) {
	chat := types.NewJID("123", types.GroupServer)
	got := retryTargets(chat, types.JID{}, false, "31611111111", "", types.JID{}, types.JID{})
	if len(got) != 2 || got[0].Sender.String() != "31611111111@s.whatsapp.net" || got[1].Sender.String() != "31611111111@lid" {
		t.Fatalf("got %+v", got)
	}
	got = retryTargets(chat, types.JID{}, false, "5", "777@lid", types.JID{}, types.JID{})
	if got[0].Sender.String() != "777@lid" {
		t.Fatalf("stored sender jid not first: %+v", got)
	}
	private := types.NewJID("42", types.HiddenUserServer)
	got = retryTargets(private, types.NewJID("316", types.DefaultUserServer), true, "", "", types.JID{}, types.JID{})
	if len(got) != 2 || got[0].Chat != private || got[1].Chat.User != "316" {
		t.Fatalf("private chat targets %+v", got)
	}
}

func TestFileGoneFromThePhoneIsRecordedAndOnlyAForcedSweepTriesAgain(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "N1", "1@lid", "video", "video_N1.mp4", false)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith404
	wa.ask = func(*mediaRow, retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return nil, whatsmeow.ErrMediaNotAvailableOnPhone
	}
	_, err := a.fetch(context.Background(), "N1", "1@lid", true)
	var me *mediaError
	if !errors.As(err, &me) || me.State != archMissing || me.Reason != reasonNotOnPhone {
		t.Fatalf("err = %v", err)
	}
	if n := a.sweep(context.Background(), false, ""); n != 0 {
		t.Fatalf("plain sweep queued %d", n)
	}
	waitSweep(t, a)
	if n := a.sweep(context.Background(), true, ""); n != 1 {
		t.Fatalf("forced sweep queued %d", n)
	}
	waitSweep(t, a)
	st, err := a.status()
	if err != nil || st.Total != 1 || st.Stored != 0 || st.NotStored[reasonNotOnPhone] != 1 {
		t.Fatalf("status %+v %v", st, err)
	}
}

func waitSweep(t *testing.T, a *mediaArchiver) {
	t.Helper()
	for i := 0; i < 200 && a.sweeping.Load(); i++ {
		time.Sleep(5 * time.Millisecond)
	}
	for len(a.backfill) > 0 {
		<-a.backfill
	}
}

func TestSilentPhoneStopsTheRequestsForAWhile(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	wa.ask = func(*mediaRow, retryTarget) (*waMmsRetry.MediaRetryNotification, error) { return nil, errPhoneNoAnswer }
	for _, id := range []string{"S1", "S2", "S3", "S4"} {
		addMedia(t, store, id, "1@lid", "image", "image_"+id+".jpg", false)
		_, _ = a.fetch(context.Background(), id, "1@lid", true)
	}
	if wa.asks != 3 {
		t.Fatalf("asked the silent phone %d times, want 3", wa.asks)
	}
	row := stateOf(t, store, "S4", "1@lid")
	if row.State != archPending || row.Reason != reasonPhoneNoAnswer {
		t.Fatalf("row = %+v", row)
	}
	// A later sweep takes them again.
	if n := a.sweep(context.Background(), false, ""); n != 4 {
		t.Fatalf("sweep queued %d, want 4", n)
	}
	waitSweep(t, a)
}

func TestMessageWithoutKeyIsStoredWhenItsLinkGivesThePlainFile(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	sum := sha256.Sum256(testPlain)
	_ = store.StoreChat("1@newsletter", "c", time.Now())
	_ = store.StoreMessage("K1", "1@newsletter", "x", "", time.Now(), false, "image", "image_K1.jpg",
		"https://mmg.whatsapp.net/v/plain.jpg?a=1", nil, sum[:], nil, 3)
	_ = store.StoreMessage("K2", "1@newsletter", "x", "", time.Now(), false, "image", "image_K2.jpg",
		"https://mmg.whatsapp.net/v/enc.jpg?a=1", nil, make([]byte, 32), nil, 3)
	wa.rawData = testPlain
	if _, err := a.fetch(context.Background(), "K1", "1@newsletter", true); err != nil {
		t.Fatal(err)
	}
	_, err := a.fetch(context.Background(), "K2", "1@newsletter", true)
	var me *mediaError
	if !errors.As(err, &me) || me.Reason != reasonNoKey || me.State != archMissing {
		t.Fatalf("err = %v", err)
	}
}

func TestMessageComingInAgainKeepsItsStoredFileAndItsKey(t *testing.T) {
	a, store, _ := newTestArchiver(t)
	addMedia(t, store, "U1", "1@lid", "image", "image_U1.jpg", false)
	if _, err := a.fetch(context.Background(), "U1", "1@lid", true); err != nil {
		t.Fatal(err)
	}
	// The same message arrives again in a history sync, this time without media details.
	if err := store.StoreMessage("U1", "1@lid", "31611111111", "", time.Now(), false, "image", "image_U1.jpg", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	row := stateOf(t, store, "U1", "1@lid")
	if row.LocalPath == "" || row.State != archStored || len(row.MediaKey) == 0 || row.URL == "" {
		t.Fatalf("row lost data: %+v", row)
	}
}

func TestArchiveColumnsAreAddedToAnExistingDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite3", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT, last_message_time TIMESTAMP);
		CREATE TABLE messages (id TEXT, chat_jid TEXT, sender TEXT, content TEXT, timestamp TIMESTAMP, is_from_me BOOLEAN,
			media_type TEXT, filename TEXT, url TEXT, media_key BLOB, file_sha256 BLOB, file_enc_sha256 BLOB, file_length INTEGER,
			PRIMARY KEY (id, chat_jid));
		INSERT INTO messages (id, chat_jid, media_type, filename) VALUES ('old', '1@lid', 'image', 'image_old.jpg');`)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	for i := 0; i < 2; i++ { // opening twice must work too
		store, err := newMessageStoreAt(path)
		if err != nil {
			t.Fatal(err)
		}
		row, err := store.loadMediaRow("old", "1@lid")
		if err != nil || row.MediaType != "image" || row.State != "" {
			t.Fatalf("row %+v %v", row, err)
		}
		store.Close()
	}
}

func TestTwoDocumentsWithTheSameNameGetTheirOwnFiles(t *testing.T) {
	if a, b := archiveFileName("document", "invoice.pdf", "AAA"), archiveFileName("document", "invoice.pdf", "BBB"); a == b {
		t.Fatalf("both %q", a)
	}
	if got := archiveFileName("document", "../../etc/passwd", "A/../B"); got != "AB_passwd" {
		t.Fatalf("got %q", got)
	}
	if got := chatDirName("../x:1@g.us"); got != "__x_1@g.us" {
		t.Fatalf("got %q", got)
	}
}

func TestWrappedAndStickerAndRoundVideoMessagesAreMedia(t *testing.T) {
	img := &waProto.ImageMessage{URL: proto.String("u"), MediaKey: []byte("k"), DirectPath: proto.String("/d"), Mimetype: proto.String("image/png")}
	wrapped := &waProto.Message{EphemeralMessage: &waProto.FutureProofMessage{Message: &waProto.Message{
		ViewOnceMessageV2: &waProto.FutureProofMessage{Message: &waProto.Message{ImageMessage: img}}}}}
	if mt, _, url, key, _, _, _ := extractMediaInfo(wrapped, "X"); mt != "image" || url != "u" || string(key) != "k" {
		t.Fatalf("wrapped image: %q %q", mt, url)
	}
	if dp, mime := extractMediaExtras(wrapped); dp != "/d" || mime != "image/png" {
		t.Fatalf("extras %q %q", dp, mime)
	}
	doc := &waProto.Message{DocumentWithCaptionMessage: &waProto.FutureProofMessage{Message: &waProto.Message{
		DocumentMessage: &waProto.DocumentMessage{FileName: proto.String("a.pdf")}}}}
	if mt, name, _, _, _, _, _ := extractMediaInfo(doc, "X"); mt != "document" || name != "a.pdf" {
		t.Fatalf("document with caption: %q %q", mt, name)
	}
	if mt, name, _, _, _, _, _ := extractMediaInfo(&waProto.Message{StickerMessage: &waProto.StickerMessage{}}, "X"); mt != "sticker" || name != "sticker_X.webp" {
		t.Fatalf("sticker: %q %q", mt, name)
	}
	if mt, _, _, _, _, _, _ := extractMediaInfo(&waProto.Message{PtvMessage: &waProto.VideoMessage{}}, "X"); mt != "video" {
		t.Fatalf("round video: %q", mt)
	}
}

func TestFileRouteServesTheStoredCopyAndSaysSo(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "H1", "1@lid", "image", "image_H1.jpg", false)
	_ = store.SetMediaExtras("H1", "1@lid", "", "", "image/jpeg")
	mux := http.DefaultServeMux
	registerMediaRoutes(a)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	get := func() (string, string, int) {
		resp, err := http.Get(srv.URL + "/api/media/file?message_id=H1&chat_jid=1@lid")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return string(body), resp.Header.Get("X-Media-Source") + "|" + resp.Header.Get("Content-Type"), resp.StatusCode
	}
	body, head, code := get()
	if code != 200 || body != string(testPlain) || head != "fetched now|image/jpeg" {
		t.Fatalf("first: %d %q %q", code, body, head)
	}
	wa.downloadErr = errors.New("WhatsApp is gone")
	body, head, code = get()
	if code != 200 || body != string(testPlain) || head != "stored copy|image/jpeg" {
		t.Fatalf("second: %d %q %q", code, body, head)
	}
	if wa.downloads != 1 {
		t.Fatalf("downloads = %d", wa.downloads)
	}
	resp, _ := http.Get(srv.URL + "/api/media/file?message_id=nope&chat_jid=1@lid")
	if resp.StatusCode != 404 {
		t.Fatalf("unknown message: %d", resp.StatusCode)
	}
}

func TestReuploadedFileIsAcceptedInEveryFormThatProvesItself(t *testing.T) {
	sum := sha256.Sum256(testPlain)
	enc := encryptForTest(t, testPlain, testKey, whatsmeow.MediaImage)
	badMAC := append(append([]byte{}, enc[:len(enc)-10]...), make([]byte, 10)...)
	for name, raw := range map[string][]byte{"normal": enc, "wrong mac": badMAC, "no mac": enc[:len(enc)-10], "not encrypted": testPlain} {
		if got, err := openMedia(raw, testKey, whatsmeow.MediaImage, sum[:]); err != nil || string(got) != string(testPlain) {
			t.Fatalf("%s: %v %q", name, err, got)
		}
	}
	if _, err := openMedia([]byte("an error page, not a file"), testKey, whatsmeow.MediaImage, sum[:]); err == nil {
		t.Fatal("rubbish was accepted")
	}
}

func TestFailedReuploadDownloadKeepsTheNewLinkAndSaysWhatCameBack(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "F1", "1@lid", "image", "image_F1.jpg", true)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	wa.rawData = []byte("an error page, not a file")
	wa.ask = func(*mediaRow, retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return success("/v/new.enc?x=1")
	}
	_, err := a.fetch(context.Background(), "F1", "1@lid", true)
	if err == nil {
		t.Fatal("stored rubbish")
	}
	row := stateOf(t, store, "F1", "1@lid")
	if row.DirectPath != "/v/new.enc?x=1" {
		t.Fatalf("new link lost: %q", row.DirectPath)
	}
	for _, want := range []string{"got 25 bytes", "link has parameters: true"} {
		if !strings.Contains(row.Err, want) {
			t.Fatalf("detail %q lacks %q", row.Err, want)
		}
	}
}

// The phone uploads the file again under another key than the message's. The archive
// then asks the phone for its own copy of the message and opens the file with that key.
func TestReuploadUnderAnotherKeyIsOpenedWithThePhonesOwnCopy(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "K1", "111@lid", "image", "image_K1.jpg", false)
	newKey := []byte("ffffffffffffffffeeeeeeeeeeeeeeee")
	sum := sha256.Sum256(testPlain)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	wa.rawData = encryptForTest(t, testPlain, newKey, whatsmeow.MediaImage)
	wa.ask = func(row *mediaRow, tg retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return success("/o1/new?x=1")
	}
	copies := 0
	a.requestCopy = func(ctx context.Context, row *mediaRow, tg retryTarget) (*events.Message, error) {
		copies++
		return &events.Message{Message: &waProto.Message{ImageMessage: &waProto.ImageMessage{
			MediaKey: newKey, FileSHA256: sum[:], FileLength: proto.Uint64(uint64(len(testPlain))), DirectPath: proto.String("/o1/new?x=1"),
		}}}, nil
	}
	path, err := a.fetch(context.Background(), "K1", "111@lid", true)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != string(testPlain) {
		t.Fatalf("stored file = %q", got)
	}
	row := stateOf(t, store, "K1", "111@lid")
	if string(row.MediaKey) != string(newKey) || row.State != archStored || copies != 1 {
		t.Fatalf("key kept = %v, state %q, copies %d", string(row.MediaKey) == string(newKey), row.State, copies)
	}
}

// The phone's copy says nothing new: recorded, and the phone is not asked a second time.
func TestPhonesCopyWithTheSameKeyIsRecordedAndNotAskedAgain(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "K2", "111@lid", "image", "image_K2.jpg", false)
	sum := sha256.Sum256(testPlain)
	wa.downloadErr = whatsmeow.ErrMediaDownloadFailedWith403
	wa.rawData = encryptForTest(t, testPlain, []byte("another key another key another k"[:32]), whatsmeow.MediaImage)
	wa.ask = func(row *mediaRow, tg retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
		return success("/o1/new?x=1")
	}
	copies := 0
	a.requestCopy = func(ctx context.Context, row *mediaRow, tg retryTarget) (*events.Message, error) {
		copies++
		return &events.Message{Message: &waProto.Message{ImageMessage: &waProto.ImageMessage{
			MediaKey: testKey, FileSHA256: sum[:], DirectPath: proto.String("/o1/new?x=1"),
		}}}, nil
	}
	for i := 0; i < 2; i++ {
		if _, err := a.fetch(context.Background(), "K2", "111@lid", true); err == nil {
			t.Fatal("a file that opens with no known key must not be stored")
		}
	}
	row := stateOf(t, store, "K2", "111@lid")
	if copies != 1 || !strings.Contains(row.Err, "phone's own copy") || !strings.Contains(row.ResendAnswer, "key same") {
		t.Fatalf("copies %d, answer %q, detail %q", copies, row.ResendAnswer, row.Err)
	}
}

// Files fetched before the archive existed are linked to their messages at the start of
// a run, without a single request to WhatsApp or the phone.
func TestFilesAlreadyOnDiskAreLinkedWithoutAskingAnyone(t *testing.T) {
	a, store, wa := newTestArchiver(t)
	addMedia(t, store, "D1", "111@lid", "image", "image_D1.jpg", false)
	rel := filepath.Join(chatDirName("111@lid"), archiveFileName("image", "image_D1.jpg", "D1"))
	if err := os.MkdirAll(filepath.Dir(filepath.Join(a.root, rel)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.root, rel), testPlain, 0o644); err != nil {
		t.Fatal(err)
	}
	if n := a.adoptExisting(); n != 1 {
		t.Fatalf("linked %d files", n)
	}
	row := stateOf(t, store, "D1", "111@lid")
	if row.State != archStored || row.LocalPath != rel || wa.downloads+wa.raws+wa.asks != 0 {
		t.Fatalf("state %q path %q requests %d", row.State, row.LocalPath, wa.downloads+wa.raws+wa.asks)
	}
}

// A document on disk (copied from the phone) is linked when its checksum is the
// message's, and left alone when it is another file.
func TestDocumentOnDiskIsLinkedOnlyWhenItIsTheRightFile(t *testing.T) {
	a, store, _ := newTestArchiver(t)
	for id, body := range map[string][]byte{"DOC1": testPlain, "DOC2": []byte("another file")} {
		addMedia(t, store, id, "111@lid", "document", "offer.pdf", false)
		abs := filepath.Join(a.root, chatDirName("111@lid"), archiveFileName("document", "offer.pdf", id))
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abs, body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if n := a.adoptExisting(); n != 1 {
		t.Fatalf("linked %d documents", n)
	}
	if stateOf(t, store, "DOC1", "111@lid").State != archStored || stateOf(t, store, "DOC2", "111@lid").State == archStored {
		t.Fatal("the wrong document was linked")
	}
}
