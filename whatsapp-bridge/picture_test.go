package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

func needFfmpeg(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
}

// testGif makes a GIF of odd size whose frames are shown for the given hundredths of a second.
func testGif(t *testing.T, delays ...int) []byte {
	t.Helper()
	g := &gif.GIF{}
	for i, d := range delays {
		f := image.NewPaletted(image.Rect(0, 0, 61, 41), color.Palette{color.White, color.RGBA{200, 0, 0, 255}, color.RGBA{0, 0, 200, 255}})
		for p := range f.Pix {
			f.Pix[p] = uint8(1 + i%2)
		}
		g.Image, g.Delay = append(g.Image, f), append(g.Delay, d)
	}
	var b bytes.Buffer
	if err := gif.EncodeAll(&b, g); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func ffmpegFile(t *testing.T, name string, args ...string) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if out, err := exec.Command("ffmpeg", append(append([]string{"-v", "error"}, args...), path)...).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestAMovingGifBecomesALoopingMp4ThatShowsItsLastFrameLongEnough(t *testing.T) {
	needFfmpeg(t)
	p, err := preparePicture(testGif(t, 100, 100, 300))
	if err != nil {
		t.Fatal(err)
	}
	if p.Mime != "video/mp4" || !p.Gif || pictureFormat(p.Data) != "mp4" {
		t.Fatalf("got %s gif=%v", p.Mime, p.Gif)
	}
	path := filepath.Join(t.TempDir(), "out.mp4")
	_ = os.WriteFile(path, p.Data, 0o600)
	if info, err := probe(context.Background(), "mp4", path); err != nil || !strings.HasPrefix(info.Format.Duration, "5.0") {
		t.Fatalf("plays %v seconds (%v), want 5", info, err)
	}
	if p.Width%2 != 0 || p.Height%2 != 0 || p.Width < 60 || p.Seconds != 5 || len(p.Thumbnail) == 0 {
		t.Fatalf("got %dx%d, %d s, thumbnail %d bytes", p.Width, p.Height, p.Seconds, len(p.Thumbnail))
	}
}

func TestStillPicturesBecomeAJpegOnWhite(t *testing.T) {
	needFfmpeg(t)
	var clear bytes.Buffer
	if err := png.Encode(&clear, image.NewNRGBA(image.Rect(0, 0, 40, 30))); err != nil {
		t.Fatal(err)
	}
	webp := ffmpegFile(t, "x.webp", "-f", "lavfi", "-i", "color=white:s=40x30", "-frames:v", "1")
	for name, data := range map[string][]byte{"transparent png": clear.Bytes(), "webp": webp, "gif with one frame": testGif(t, 0)} {
		p, err := preparePicture(data)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		img, err := jpeg.Decode(bytes.NewReader(p.Data))
		if err != nil || p.Mime != "image/jpeg" || p.Gif {
			t.Fatalf("%s: %v %s gif=%v", name, err, p.Mime, p.Gif)
		}
		if name == "gif with one frame" {
			continue
		}
		if r, g, b, _ := img.At(10, 10).RGBA(); r>>8 < 250 || g>>8 < 250 || b>>8 < 250 {
			t.Fatalf("%s: the background is not white: %d %d %d", name, r>>8, g>>8, b>>8)
		}
	}
}

func TestAPhotoStandsUprightAndLosesItsMetadata(t *testing.T) {
	needFfmpeg(t)
	var b bytes.Buffer
	if err := jpeg.Encode(&b, image.NewRGBA(image.Rect(0, 0, 80, 40)), nil); err != nil {
		t.Fatal(err)
	}
	// An Exif block with one entry: orientation 6 (turn a quarter to the right), then a text to look for.
	exif := append([]byte("Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x06\x00\x00\x00\x00\x00\x00"), "SECRETPLACE"...)
	n := len(exif) + 2
	photo := append(append([]byte{0xff, 0xd8, 0xff, 0xe1, byte(n >> 8), byte(n)}, exif...), b.Bytes()[2:]...)
	p, err := preparePicture(photo)
	if err != nil {
		t.Fatal(err)
	}
	if p.Width != 40 || p.Height != 80 {
		t.Fatalf("not turned: %dx%d", p.Width, p.Height)
	}
	if bytes.Contains(p.Data, []byte("SECRETPLACE")) {
		t.Fatal("the metadata is still in the picture")
	}
}

func TestVideosKeepTheirSoundAndAreMadePlayable(t *testing.T) {
	needFfmpeg(t)
	in := []string{"-f", "lavfi", "-i", "testsrc=s=64x48:d=2:r=10", "-f", "lavfi", "-i", "sine=d=2"}
	ready := ffmpegFile(t, "a.mp4", append(in, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac")...)
	old := ffmpegFile(t, "b.mp4", append(in, "-c:v", "mpeg4", "-c:a", "aac")...)
	for name, data := range map[string][]byte{"ready": ready, "old codec": old} {
		p, err := preparePicture(data)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		path := filepath.Join(t.TempDir(), "out.mp4")
		_ = os.WriteFile(path, p.Data, 0o600)
		info, err := probe(context.Background(), "mp4", path)
		if err != nil || len(info.Streams) != 2 || info.Streams[0].CodecName != "h264" || p.Gif || p.Seconds != 2 {
			t.Fatalf("%s: %v %+v gif=%v %d s", name, err, info, p.Gif, p.Seconds)
		}
	}
}

func TestFilesThatCannotBeSentAreRefusedWithTheReason(t *testing.T) {
	needFfmpeg(t)
	moving := append([]byte("RIFF\x00\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00\x02"), make([]byte, 40)...)
	for want, data := range map[string][]byte{
		"use JPEG, PNG": []byte("#!/bin/sh\necho hello"),
		"moving WebP":   moving,
		"could not":     append([]byte("\x89PNG\r\n\x1a\n"), "broken"...),
	} {
		if _, err := preparePicture(data); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("want %q, got %v", want, err)
		}
	}
	rec := httptest.NewRecorder()
	handlePreparePicture(rec, httptest.NewRequest("POST", "/api/media/prepare", bytes.NewReader(make([]byte, maxPictureBytes+1))))
	if rec.Code != 413 {
		t.Fatalf("a file over the limit gave %d", rec.Code)
	}
}

func TestWithoutFfmpegThePictureIsRefused(t *testing.T) {
	gif := testGif(t, 10, 10)
	t.Setenv("PATH", t.TempDir())
	if _, err := preparePicture(gif); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("got %v", err)
	}
}

type fakeWhatsApp struct {
	offline   bool
	uploadErr error
	sendErr   error
	kind      whatsmeow.MediaType
	to        types.JID
	sent      []*waProto.Message
	recorded  []string
}

func (f *fakeWhatsApp) sender() pictureSender {
	return pictureSender{
		connected: func() bool { return !f.offline },
		context: func(_ types.JID, m string, _ []string, reply string) (string, *waProto.ContextInfo, error) {
			if reply == "" {
				return m, nil, nil
			}
			return m, &waProto.ContextInfo{StanzaID: &reply}, nil
		},
		upload: func(_ context.Context, data []byte, kind whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
			f.kind = kind
			return whatsmeow.UploadResponse{URL: "https://mmg.whatsapp.net/x", FileLength: uint64(len(data))}, f.uploadErr
		},
		send: func(_ context.Context, to types.JID, m *waProto.Message) (whatsmeow.SendResponse, error) {
			f.to, f.sent = to, append(f.sent, m)
			return whatsmeow.SendResponse{ID: "3EB0TEST"}, f.sendErr
		},
		record: func(_ types.JID, _ *waProto.Message, id string, _ time.Time) error {
			f.recorded = append(f.recorded, id)
			return errors.New("disk full") // must not turn a sent message into a failure
		},
	}
}

func postMedia(t *testing.T, f *fakeWhatsApp, req sendMediaRequest) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(req)
	rec := httptest.NewRecorder()
	handleSendMedia(f.sender())(rec, httptest.NewRequest("POST", "/api/send-media", bytes.NewReader(body)))
	var answer map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil {
		t.Fatalf("%v: %s", err, rec.Body)
	}
	return rec.Code, answer
}

func TestAPreparedPictureIsSentWithItsCaption(t *testing.T) {
	needFfmpeg(t)
	p, err := preparePicture(testGif(t, 50, 50))
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeWhatsApp{}
	code, answer := postMedia(t, f, sendMediaRequest{Recipient: "1203@g.us", Message: "Привет *hallo*", ReplyTo: "ABC", Media: p.Data, Mime: p.Mime, Gif: true})
	if code != 200 || answer["success"] != true || !strings.Contains(answer["message"].(string), "3EB0TEST") {
		t.Fatalf("%d %v", code, answer)
	}
	v := f.sent[0].GetVideoMessage()
	if v.GetCaption() != "Привет *hallo*" || !v.GetGifPlayback() || v.GetWidth() == 0 || len(v.GetJPEGThumbnail()) == 0 || v.GetContextInfo().GetStanzaID() != "ABC" {
		t.Fatalf("wrong message: %v", v)
	}
	if f.to.Server != types.GroupServer || f.kind != whatsmeow.MediaVideo || len(f.recorded) != 1 {
		t.Fatalf("to %v kind %v recorded %v", f.to, f.kind, f.recorded)
	}
}

func TestAPictureThatDoesNotLeaveSaysSoAndAnUnclearSendSaysNeither(t *testing.T) {
	needFfmpeg(t)
	p, err := preparePicture(testGif(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	req := sendMediaRequest{Recipient: "31600000001", Message: "x", Media: p.Data, Mime: p.Mime}

	for name, f := range map[string]*fakeWhatsApp{"offline": {offline: true}, "upload": {uploadErr: errors.New("no route")}} {
		if code, answer := postMedia(t, f, req); code != 422 || answer["success"] != false || len(f.sent) != 0 {
			t.Fatalf("%s: %d %v sent %d", name, code, answer, len(f.sent))
		}
	}
	code, answer := postMedia(t, &fakeWhatsApp{sendErr: errors.New("timed out")}, req)
	if _, said := answer["success"]; code != 502 || said {
		t.Fatalf("an unclear send must not claim anything: %d %v", code, answer)
	}

	f := &fakeWhatsApp{}
	long, raw, none := req, req, req
	long.Message = strings.Repeat("я", maxCaption+1)
	raw.Media = testGif(t, 10, 10)
	none.Media = nil
	for _, bad := range []sendMediaRequest{long, raw, none, {Media: p.Data, Mime: p.Mime}} {
		if code, answer := postMedia(t, f, bad); code < 400 || answer["success"] != false {
			t.Fatalf("%d %v", code, answer)
		}
	}
	if len(f.sent) != 0 {
		t.Fatal("something was sent")
	}
}

func ptrTo(s string) *string { return &s }

func TestTheTextUnderAPictureIsStored(t *testing.T) {
	caption := ptrTo("Kijk *hier*")
	doc := &waProto.Message{DocumentMessage: &waProto.DocumentMessage{Caption: caption}}
	for name, msg := range map[string]*waProto.Message{
		"image":    {ImageMessage: &waProto.ImageMessage{Caption: caption}},
		"video":    {VideoMessage: &waProto.VideoMessage{Caption: caption}},
		"document": doc,
		"wrapped":  {DocumentWithCaptionMessage: &waProto.FutureProofMessage{Message: doc}},
	} {
		if got := extractTextContent(msg); got != *caption {
			t.Errorf("%s: %q", name, got)
		}
	}
	if got := extractTextContent(&waProto.Message{ImageMessage: &waProto.ImageMessage{}}); got != "" {
		t.Errorf("picture without text: %q", got)
	}
}
