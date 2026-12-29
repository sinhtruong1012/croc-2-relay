package croc

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v10/src/tcp"
)

func TestParseBanner(t *testing.T) {
	ports, peers := parseBanner("9010,9011;peers=1.2.3.4:9109, 5.6.7.8,1.2.3.4:9109")
	if strings.Join(ports, " ") != "9010 9011" || strings.Join(peers, " ") != "1.2.3.4:9109 5.6.7.8:9009" {
		t.Fatal(ports, peers)
	}
	if ports, peers = parseBanner("9010,9011"); len(ports) != 2 || peers != nil {
		t.Fatal("banner của relay gốc phải giữ nguyên", ports, peers)
	}
	if CheckPeers("a:1,b:2") != nil || CheckPeers("http://a") == nil || CheckPeers("a,b,c,d") == nil {
		t.Fatal("CheckPeers sai")
	}
}

// startRelay chạy một relay 5 cổng trong chính tiến trình test; gọi hàm trả về
// để tắt nó.
func startRelay(base int, peers string) context.CancelFunc {
	ctx, cancel := context.WithCancel(context.Background())
	var ports []string
	for i := 1; i < 5; i++ {
		ports = append(ports, fmt.Sprint(base+i))
	}
	banner := strings.Join(ports, ",")
	if peers != "" {
		banner += tcp.PeersMark + peers
	}
	go tcp.RunCtx(ctx, "error", "127.0.0.1", fmt.Sprint(base), "pass123", banner)
	for _, p := range ports {
		go tcp.RunCtx(ctx, "error", "127.0.0.1", p, "pass123")
	}
	return cancel
}

// TestKillRelay gửi một file qua hai relay rồi tắt một relay giữa chừng.
func TestKillRelay(t *testing.T) {
	for i, victim := range []string{"không tắt", "tắt A", "tắt B"} {
		t.Run(victim, func(t *testing.T) {
			base := 18100 + i*100
			peer := fmt.Sprintf("127.0.0.1:%d", base+50)
			stopB := startRelay(base+50, "")
			stopA := startRelay(base, peer)
			defer stopA()
			defer stopB()
			time.Sleep(300 * time.Millisecond)

			dir := t.TempDir()
			src := filepath.Join(dir, "multi-relay-test.bin")
			want := make([]byte, 12<<20)
			rand.Read(want)
			if err := os.WriteFile(src, want, 0o644); err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(dir, "out")
			os.Mkdir(out, 0o755)
			t.Chdir(out)

			opts := Options{
				SharedSecret:  fmt.Sprintf("%d-aa-bb-cc", 8200+i),
				RelayAddress:  fmt.Sprintf("127.0.0.1:%d", base),
				RelayPassword: "pass123", NoPrompt: true, DisableLocal: true,
				Curve: "siec", Overwrite: true, DisableClipboard: true,
			}
			so := opts
			so.IsSender, so.ThrottleUpload = true, "3M"
			sender, err := New(so)
			if err != nil {
				t.Fatal(err)
			}
			receiver, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			errs := make(chan error, 2)
			go func() {
				files, empty, n, err := GetFilesInfo([]string{src}, false, false, nil)
				if err == nil {
					err = sender.Send(files, empty, n)
				}
				errs <- err
			}()
			time.Sleep(500 * time.Millisecond)
			go func() { errs <- receiver.Receive() }()
			time.Sleep(1500 * time.Millisecond)
			switch i {
			case 1:
				stopA()
			case 2:
				stopB()
			}
			for n := 0; n < 2; n++ {
				select {
				case err := <-errs:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(40 * time.Second):
					t.Fatal("treo")
				}
			}
			got, err := os.ReadFile(filepath.Join(out, "multi-relay-test.bin"))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal("file nhận được không giống file gửi", err)
			}
			if i > 0 && len(sender.multi.lost) == 0 {
				t.Fatal("relay chưa bị tắt trong lúc gửi, bài test không có ý nghĩa")
			}
		})
	}
}
