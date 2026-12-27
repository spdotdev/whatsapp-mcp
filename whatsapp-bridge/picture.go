package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// Pictures, moving pictures and videos with a caption, sent in two calls:
//
//	POST /api/media/prepare  the raw file in, the file as WhatsApp plays it out (nothing is sent)
//	POST /api/send-media     sends such a prepared file with its caption
//
// WhatsApp does not play GIF files: a moving picture is an MP4 with the GIF flag. The conversion is
// its own step so that the owner sees, before saying yes, exactly the file that will leave.
//
// The names are new on purpose. An older bridge answers 404 on them, so a picture can never go out
// as its caption alone.

const (
	maxPictureBytes = 16 << 20 // WhatsApp's own limit for videos and pictures
	maxPictureSide  = 2048
	maxCaption      = 1024
	pictureTimeout  = 90 * time.Second
)

// One conversion at a time: the server is small.
var pictureMu sync.Mutex

// pictureTmp is where conversions put their short-lived files. The service may write in its store only
// (ProtectSystem=strict), so main sets it to that folder; empty means the system's own temporary folder.
var pictureTmp string

type picture struct {
	Data          []byte
	Mime          string // image/jpeg or video/mp4
	Gif           bool   // plays by itself, in a loop, without sound
	Width, Height uint32
	Seconds       uint32
	Thumbnail     []byte
}

// pictureFormat names the ffmpeg input format of a file by its first bytes; "" when it is not one we send.
func pictureFormat(data []byte) string {
	switch {
	case bytes.HasPrefix(data, []byte("\xff\xd8\xff")):
		return "jpeg_pipe"
	case bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n")):
		return "png_pipe"
	case bytes.HasPrefix(data, []byte("GIF87a")), bytes.HasPrefix(data, []byte("GIF89a")):
		return "gif"
	case len(data) > 21 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return "webp_pipe"
	case len(data) > 12 && string(data[4:8]) == "ftyp":
		return "mp4"
	}
	return ""
}

// movingWebp reads the animation bit of the extended header. ffmpeg cannot read such files.
func movingWebp(data []byte) bool {
	return len(data) > 21 && string(data[12:16]) == "VP8X" && data[20]&0x02 != 0
}

type probed struct {
	Streams []struct {
		CodecType string `json:"codec_type"`
		CodecName string `json:"codec_name"`
		PixFmt    string `json:"pix_fmt"`
		Width     uint32 `json:"width"`
		Height    uint32 `json:"height"`
		Frames    string `json:"nb_read_packets"`
	} `json:"streams"`
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
}

func runTool(ctx context.Context, name string, args ...string) ([]byte, error) {
	var out, errOut bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("%s is not installed on the server", name)
		}
		if ctx.Err() != nil {
			return nil, errors.New("converting the picture took too long")
		}
		why := strings.TrimSpace(errOut.String())
		if len(why) > 300 {
			why = why[len(why)-300:]
		}
		return nil, fmt.Errorf("%s could not read this file: %s", name, why)
	}
	return out.Bytes(), nil
}

func probe(ctx context.Context, format, path string) (*probed, error) {
	out, err := runTool(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-f", format,
		"-count_packets", "-show_streams", "-show_format", "-of", "json", path)
	if err != nil {
		return nil, err
	}
	var p probed
	if err := json.Unmarshal(out, &p); err != nil {
		return nil, fmt.Errorf("ffprobe gave no readable answer: %w", err)
	}
	return &p, nil
}

// gifTiming gives the whole playing time of a GIF, how long its last frame stands, and a steady frame rate
// on which every frame change falls. GIF times are hundredths of a second and may differ per frame.
func gifTiming(ctx context.Context, path string) (total, last float64, rate string, err error) {
	out, err := runTool(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-f", "gif",
		"-select_streams", "v:0", "-show_entries", "packet=duration_time", "-of", "csv=p=0", path)
	if err != nil {
		return 0, 0, "", err
	}
	sum, step, frame := 0, 0, 0
	for _, line := range strings.Fields(string(out)) {
		d, err := strconv.ParseFloat(strings.Trim(line, ","), 64)
		if err != nil || d <= 0 {
			return 0, 0, "", errors.New("the GIF does not say how long its frames stand")
		}
		frame = int(d*100 + 0.5)
		sum += frame
		a, b := step, frame
		for b != 0 {
			a, b = b, a%b
		}
		step = a
	}
	if step == 0 {
		return 0, 0, "", errors.New("the GIF has no frames")
	}
	if sum > 5*60*100 {
		return 0, 0, "", errors.New("the GIF plays longer than 5 minutes")
	}
	// Between 10 and 50 frames a second, which every phone plays.
	rate = fmt.Sprintf("%d/%d", 100*((step+9)/10), step)
	if step < 2 {
		rate = "50"
	}
	return float64(sum) / 100, float64(frame) / 100, rate, nil
}

func inPictureDir(work func(ctx context.Context, dir string) error) error {
	pictureMu.Lock()
	defer pictureMu.Unlock()
	dir, err := os.MkdirTemp(pictureTmp, ".wa-picture-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(context.Background(), pictureTimeout)
	defer cancel()
	return work(ctx, dir)
}

// preparePicture turns a file into what WhatsApp shows on every phone: a JPEG, or an H.264 MP4 that
// carries the GIF flag when it came from a moving GIF. Metadata (a photo's place, for example) is left out.
func preparePicture(data []byte) (*picture, error) {
	format := pictureFormat(data)
	if format == "" {
		return nil, errors.New("not a picture that can be sent: use JPEG, PNG, GIF, WebP or MP4")
	}
	if format == "webp_pipe" && movingWebp(data) {
		return nil, errors.New("a moving WebP cannot be converted: use the GIF or MP4 of the same picture")
	}
	var result *picture
	err := inPictureDir(func(ctx context.Context, dir string) error {
		in := filepath.Join(dir, "in")
		if err := os.WriteFile(in, data, 0o600); err != nil {
			return err
		}
		info, err := probe(ctx, format, in)
		if err != nil {
			return err
		}
		var video, playable, moving bool
		for _, s := range info.Streams {
			switch {
			case s.CodecType == "video" && !video:
				video = true
				if uint64(s.Width)*uint64(s.Height) > 50_000_000 {
					return fmt.Errorf("the picture is too large (%d x %d)", s.Width, s.Height)
				}
				playable = s.CodecName == "h264" && s.PixFmt == "yuv420p"
				frames, _ := strconv.Atoi(s.Frames)
				moving = frames > 1
			case s.CodecType == "audio":
				playable = playable && s.CodecName == "aac"
			}
		}
		if !video {
			return errors.New("the file holds no picture")
		}

		base := []string{"-v", "error", "-nostdin", "-y", "-threads", "2", "-protocol_whitelist", "file", "-f", format, "-i", in, "-map_metadata", "-1", "-map_chapters", "-1"}
		// Never larger than maxPictureSide; even sides, which H.264 needs.
		size := fmt.Sprintf("scale='min(iw,%d)':'min(ih,%d)':force_original_aspect_ratio=decrease:force_divisible_by=2", maxPictureSide, maxPictureSide)
		// A transparent picture gets a white background, else the see-through parts turn black.
		// Not drawbox: ffmpeg 5.1, which Debian 12 has, crashes on it.
		white := "format=rgba,split[a][b];[a]lutrgb=r=255:g=255:b=255:a=255[bg];[bg][b]overlay=format=auto:shortest=1,"
		h264 := []string{"-c:v", "libx264", "-preset", "medium", "-crf", "20", "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-f", "mp4"}

		var out, mime string
		var args []string
		switch {
		case format == "gif" && moving:
			out, mime = filepath.Join(dir, "out.mp4"), "video/mp4"
			total, last, rate, err := gifTiming(ctx, in)
			if err != nil {
				return err
			}
			// Some ffmpeg versions drop the time the last frame stands: hold it, then cut at the real length.
			steady := fmt.Sprintf("fps=%s,tpad=stop_mode=clone:stop_duration=%.2f,", rate, last)
			args = append(append(base, "-an", "-vf", white+steady+size, "-t", fmt.Sprintf("%.2f", total)), h264...)
		case format != "mp4":
			out, mime = filepath.Join(dir, "out.jpg"), "image/jpeg"
			args = append(base, "-vf", white+size, "-frames:v", "1", "-q:v", "2", "-f", "mjpeg", "-pix_fmt", "yuvj420p")
		case playable:
			out, mime = filepath.Join(dir, "out.mp4"), "video/mp4"
			args = append(base, "-map", "0:v:0", "-map", "0:a:0?", "-c", "copy", "-movflags", "+faststart", "-f", "mp4")
		default:
			out, mime = filepath.Join(dir, "out.mp4"), "video/mp4"
			args = append(append(base, "-map", "0:v:0", "-map", "0:a:0?", "-c:a", "aac", "-vf", size), h264...)
		}
		if _, err := runTool(ctx, "ffmpeg", append(args, out)...); err != nil {
			return err
		}
		ready, err := os.ReadFile(out)
		if err != nil {
			return err
		}
		if len(ready) > maxPictureBytes {
			return errors.New("the converted file is larger than the 16 MB WhatsApp takes")
		}
		result, err = describePicture(ctx, dir, ready, mime, format == "gif" && moving)
		return err
	})
	return result, err
}

// describePicture reads the sizes and makes the small preview that chats show before the file is loaded.
func describePicture(ctx context.Context, dir string, data []byte, mime string, gif bool) (*picture, error) {
	format := map[string]string{"image/jpeg": "jpeg_pipe", "video/mp4": "mp4"}[mime]
	if format == "" || pictureFormat(data) != format {
		return nil, errors.New("not a prepared picture: send the file through /api/media/prepare first")
	}
	in, thumb := filepath.Join(dir, "ready"), filepath.Join(dir, "thumb.jpg")
	if err := os.WriteFile(in, data, 0o600); err != nil {
		return nil, err
	}
	info, err := probe(ctx, format, in)
	if err != nil {
		return nil, err
	}
	p := &picture{Data: data, Mime: mime, Gif: gif && mime == "video/mp4"}
	for _, s := range info.Streams {
		if s.CodecType == "video" {
			p.Width, p.Height = s.Width, s.Height
			break
		}
	}
	if p.Width == 0 || p.Height == 0 {
		return nil, errors.New("the file holds no picture")
	}
	if mime == "video/mp4" {
		if d, err := strconv.ParseFloat(info.Format.Duration, 64); err == nil {
			p.Seconds = uint32(max(1, int(d+0.5)))
		}
	}
	if _, err := runTool(ctx, "ffmpeg", "-v", "error", "-nostdin", "-y", "-protocol_whitelist", "file", "-f", format, "-i", in,
		"-frames:v", "1", "-vf", "scale=100:100:force_original_aspect_ratio=decrease", "-q:v", "6", "-f", "mjpeg", "-pix_fmt", "yuvj420p", thumb); err != nil {
		return nil, err
	}
	p.Thumbnail, err = os.ReadFile(thumb)
	return p, err
}

// pictureMessage builds the WhatsApp message around an uploaded file.
func pictureMessage(p *picture, up whatsmeow.UploadResponse, caption string, ctxInfo *waProto.ContextInfo) *waProto.Message {
	var text *string
	if caption != "" {
		text = proto.String(caption)
	}
	if p.Mime == "image/jpeg" {
		return &waProto.Message{ImageMessage: &waProto.ImageMessage{
			Caption: text, Mimetype: proto.String(p.Mime), ContextInfo: ctxInfo,
			Width: proto.Uint32(p.Width), Height: proto.Uint32(p.Height), JPEGThumbnail: p.Thumbnail,
			URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
		}}
	}
	return &waProto.Message{VideoMessage: &waProto.VideoMessage{
		Caption: text, Mimetype: proto.String(p.Mime), ContextInfo: ctxInfo, GifPlayback: proto.Bool(p.Gif),
		Width: proto.Uint32(p.Width), Height: proto.Uint32(p.Height), Seconds: proto.Uint32(p.Seconds), JPEGThumbnail: p.Thumbnail,
		URL: proto.String(up.URL), DirectPath: proto.String(up.DirectPath), MediaKey: up.MediaKey,
		FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: proto.Uint64(up.FileLength),
	}}
}

type sendMediaRequest struct {
	Recipient string   `json:"recipient"`
	Message   string   `json:"message"`
	Mentions  []string `json:"mentions,omitempty"`
	ReplyTo   string   `json:"reply_to,omitempty"`
	Media     []byte   `json:"media"` // base64 in JSON
	Mime      string   `json:"mime"`
	Gif       bool     `json:"gif"`
}

// errUnclear marks a failure after which the message may still have gone out.
var errUnclear = errors.New("WhatsApp did not confirm the message, it may have gone out")

// pictureSender is what the send step needs from WhatsApp; tests put their own in its place.
type pictureSender struct {
	connected func() bool
	context   func(to types.JID, message string, mentions []string, replyTo string) (string, *waProto.ContextInfo, error)
	upload    func(ctx context.Context, data []byte, kind whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
	send      func(ctx context.Context, to types.JID, msg *waProto.Message) (whatsmeow.SendResponse, error)
	record    func(to types.JID, msg *waProto.Message, id string, at time.Time) error
}

func (s pictureSender) deliver(req sendMediaRequest) (string, error) {
	if !s.connected() {
		return "", errors.New("Not connected to WhatsApp")
	}
	to := types.JID{User: req.Recipient, Server: types.DefaultUserServer}
	if strings.Contains(req.Recipient, "@") {
		var err error
		if to, err = types.ParseJID(req.Recipient); err != nil {
			return "", fmt.Errorf("Error parsing JID: %v", err)
		}
	}
	var p *picture
	if err := inPictureDir(func(ctx context.Context, dir string) (err error) {
		p, err = describePicture(ctx, dir, req.Media, req.Mime, req.Gif)
		return err
	}); err != nil {
		return "", err
	}
	caption, ctxInfo, err := s.context(to, req.Message, req.Mentions, req.ReplyTo)
	if err != nil {
		return "", err
	}
	kind := whatsmeow.MediaImage
	if p.Mime == "video/mp4" {
		kind = whatsmeow.MediaVideo
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	up, err := s.upload(ctx, p.Data, kind)
	if err != nil {
		return "", fmt.Errorf("Error uploading media: %v", err)
	}
	msg := pictureMessage(p, up, caption, ctxInfo)
	resp, err := s.send(ctx, to, msg)
	if err != nil {
		return "", fmt.Errorf("%w (%v)", errUnclear, err)
	}
	// A failure to save must not turn a delivered message into an error for the caller.
	if err := s.record(to, msg, resp.ID, resp.Timestamp); err != nil {
		fmt.Printf("Could not save the sent message %s: %v\n", resp.ID, err)
	}
	return resp.ID, nil
}

func pictureSenderFor(client *whatsmeow.Client, store *MessageStore) pictureSender {
	return pictureSender{
		connected: client.IsConnected,
		context: func(to types.JID, message string, mentions []string, replyTo string) (string, *waProto.ContextInfo, error) {
			return messageContext(client, store, to, message, mentions, replyTo)
		},
		upload: client.Upload,
		send: func(ctx context.Context, to types.JID, msg *waProto.Message) (whatsmeow.SendResponse, error) {
			return client.SendMessage(ctx, to, msg)
		},
		record: func(to types.JID, msg *waProto.Message, id string, at time.Time) error {
			var own string
			if client.Store.ID != nil {
				own = client.Store.ID.User
			}
			return recordSentMessage(store, own, to, msg, id, at)
		},
	}
}

func pictureAnswer(w http.ResponseWriter, status int, body map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func registerPictureRoutes(mux *http.ServeMux, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/media/prepare", handlePreparePicture)
	mux.HandleFunc("/api/send-media", handleSendMedia(pictureSenderFor(client, store)))
}

func handlePreparePicture(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPictureBytes))
	if err != nil {
		pictureAnswer(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "message": "the file could not be read or is larger than 16 MB"})
		return
	}
	p, err := preparePicture(data)
	if err != nil {
		pictureAnswer(w, http.StatusUnprocessableEntity, map[string]any{"success": false, "message": err.Error()})
		return
	}
	h := w.Header()
	h.Set("Content-Type", p.Mime)
	h.Set("Content-Length", strconv.Itoa(len(p.Data)))
	h.Set("X-Media-Gif", strconv.FormatBool(p.Gif))
	h.Set("X-Media-Width", strconv.Itoa(int(p.Width)))
	h.Set("X-Media-Height", strconv.Itoa(int(p.Height)))
	h.Set("X-Media-Seconds", strconv.Itoa(int(p.Seconds)))
	_, _ = w.Write(p.Data)
}

func handleSendMedia(sender pictureSender) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req sendMediaRequest
		// base64 makes the file a third larger.
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxPictureBytes/3*4+1<<16)).Decode(&req); err != nil {
			pictureAnswer(w, http.StatusBadRequest, map[string]any{"success": false, "message": "Invalid request format"})
			return
		}
		refuse := ""
		switch {
		case req.Recipient == "":
			refuse = "Recipient is required"
		case len(req.Media) == 0:
			refuse = "The picture is missing"
		case len([]rune(req.Message)) > maxCaption:
			refuse = fmt.Sprintf("The text under a picture can have at most %d characters", maxCaption)
		}
		if refuse != "" {
			pictureAnswer(w, http.StatusBadRequest, map[string]any{"success": false, "message": refuse})
			return
		}
		id, err := sender.deliver(req)
		switch {
		case errors.Is(err, errUnclear):
			// No "success" field: neither yes nor no.
			pictureAnswer(w, http.StatusBadGateway, map[string]any{"message": err.Error()})
		case err != nil:
			pictureAnswer(w, http.StatusUnprocessableEntity, map[string]any{"success": false, "message": err.Error()})
		default:
			pictureAnswer(w, http.StatusOK, map[string]any{"success": true, "message": fmt.Sprintf("Message sent to %s (ID: %s)", req.Recipient, id)})
		}
	}
}
