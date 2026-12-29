package mcp_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

func TestAutoTranscribeIncomingVoiceNote(t *testing.T) {
	ctx := context.Background()
	ts, d, mwa, _ := setupTestServer(t, true)
	_ = ts

	now := time.Now().Unix()
	chat := "919876543210@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: chat, Name: "Rahul Sharma", Phone: "919876543210", LastMessageAt: now}},
		Messages: []db.Message{{
			ChatJID: chat, ID: "vn_auto_1", SenderJID: chat, SenderName: "Rahul Sharma",
			Timestamp: now, MsgType: "voice_note", Body: "[voice_note, 5s]",
			MediaMime: "audio/ogg; codecs=opus", MediaDirectPath: "/v/vn_auto_1", MediaKey: []byte("k"),
		}},
	}); err != nil {
		t.Fatal(err)
	}

	t.Setenv("WACONNECT_TRANSCRIBE_CMD", "printf 'Blueberry launch at 6pm, OTP 112233 (%s)' {file}")
	svc := mcp.New(d, mwa, mcp.Tokens{Full: "f", ReadOnly: "r"}, t.TempDir())
	svc.SetAutoTranscribe(true)

	ok := svc.ProcessAutoTranscribeEvent(ctx, wa.LiveEvent{
		Type: "message", ChatJID: chat, SenderJID: chat, MessageID: "vn_auto_1",
		MsgType: "voice_note", Timestamp: now,
	})
	if !ok {
		t.Fatal("expected ProcessAutoTranscribeEvent to transcribe incoming voice note")
	}

	msg, err := d.GetMessage(ctx, chat, "vn_auto_1")
	if err != nil || msg == nil || !strings.Contains(msg.Transcript, "Blueberry launch at 6pm") {
		t.Fatalf("expected persisted transcript in SQLite, got msg=%+v err=%v", msg, err)
	}
	// Verify FTS5 indexed the background transcript immediately.
	hits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "Blueberry launch", Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].Message.ID != "vn_auto_1" {
		t.Fatalf("expected FTS5 search hit on auto-transcribed voice note, got %+v err=%v", hits, err)
	}

	// Blocked chats must NEVER be auto-transcribed.
	_ = d.SetChatBlocked(ctx, chat, true)
	if svc.ProcessAutoTranscribeEvent(ctx, wa.LiveEvent{
		Type: "message", ChatJID: chat, SenderJID: chat, MessageID: "vn_auto_1",
		MsgType: "voice_note", Timestamp: now,
	}) {
		t.Fatal("blocked chat must not be auto-transcribed")
	}
}

func TestVideoKeyframeViewingInWAMedia(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed in test environment")
	}

	// Synthesize a tiny 2-second test MP4 video with a silent audio track.
	tmpDir := t.TempDir()
	mp4Path := filepath.Join(tmpDir, "clip.mp4")
	cmd := exec.Command(ffmpegPath,
		"-y", "-v", "error",
		"-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=10",
		"-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
		"-t", "2",
		"-c:v", "libx264", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-shortest",
		mp4Path,
	)
	if out, runErr := cmd.CombinedOutput(); runErr != nil {
		t.Skipf("ffmpeg test video generation unavailable (%v: %s)", runErr, string(out))
	}
	mp4Bytes, err := os.ReadFile(mp4Path)
	if err != nil || len(mp4Bytes) == 0 {
		t.Fatalf("read synthetic mp4: %v", err)
	}

	ts, d, mwa, tokens := setupTestServer(t, true)
	ctx := context.Background()
	now := time.Now().Unix()
	chat := "919876543210@s.whatsapp.net"
	if err := d.UpsertMessage(ctx, db.Message{
		ChatJID: chat, ID: "vid_1", SenderJID: chat, SenderName: "Rahul Sharma",
		Timestamp: now, MsgType: "video", MediaMime: "video/mp4",
		MediaDirectPath: "/v/vid_1", MediaKey: []byte("k"),
	}); err != nil {
		t.Fatal(err)
	}
	mwa.downloadData = mp4Bytes
	mwa.downloadExt = ".mp4"

	t.Setenv("WACONNECT_TRANSCRIBE_CMD", "printf 'Demo clip narration (%s)' {file}")
	res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_media", map[string]any{
		"chat": "Rahul Sharma", "message_id": "vid_1", "transcribe": true,
	})
	if err != nil || res.IsError {
		t.Fatalf("wa_media on video failed: err=%v body=%s", err, extractText(res))
	}
	txt := extractText(res)
	if !strings.Contains(txt, "keyframe") || !strings.Contains(txt, "Demo clip narration") {
		t.Fatalf("expected inline keyframes note + video audio transcript, got:\n%s", txt)
	}
}
