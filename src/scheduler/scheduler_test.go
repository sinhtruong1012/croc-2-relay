package scheduler

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

// run giả lập việc gửi: mỗi kênh có tốc độ riêng (byte/giây); dieAfter[i] > 0
// nghĩa là kênh i chết sau khi giao được chừng đó chunk.
func run(t *testing.T, size int64, missing []int64, speed []float64, dieAfter []int) (*Scheduler, []byte) {
	t.Helper()
	s := New(len(speed))
	got := make([]byte, size)
	var mu sync.Mutex
	var left int64
	for _, g := range segments(size, missing) {
		left += g.to - g.from
	}
	s.StartFile(0, size, missing)
	var wg sync.WaitGroup
	for i := range speed {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; ; n++ {
				c, ok := s.Next(i)
				if !ok {
					return
				}
				if dieAfter != nil && dieAfter[i] > 0 && n == dieAfter[i] {
					s.LaneDown(i)
					return
				}
				s.Sent(i, c, time.Now())
				time.Sleep(time.Duration(float64(c.Len) / speed[i] * float64(time.Second)))
				mu.Lock()
				for k := c.Offset; k < c.Offset+int64(c.Len); k++ {
					got[k]++
				}
				s.Ack(i, c, time.Now())
				left -= int64(c.Len)
				if left == 0 {
					s.Stop()
				}
				mu.Unlock()
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("treo: gửi mãi không xong")
	}
	return s, got
}

func wantOnce(t *testing.T, got []byte) {
	t.Helper()
	if n := bytes.Count(got, []byte{1}); n != len(got) {
		t.Fatalf("có %d/%d byte không được gửi đúng một lần", len(got)-n, len(got))
	}
}

func TestSizes(t *testing.T) {
	for _, size := range []int64{1, BlockSize - 1, BlockSize, BlockSize + 1, 5*1024*1024 + 7} {
		_, got := run(t, size, nil, []float64{5e7, 5e7}, nil)
		wantOnce(t, got)
	}
}

func TestSlowLaneGetsLessAndSmaller(t *testing.T) {
	s, got := run(t, 12*1024*1024, nil, []float64{8e6, 1e6}, nil)
	wantOnce(t, got)
	st := s.Stats()
	share := float64(st[1].Bytes) / float64(st[0].Bytes+st[1].Bytes)
	if share > 0.25 {
		t.Fatalf("kênh chậm vẫn chở %.0f%%", share*100)
	}
	if st[1].Bytes/st[1].Chunks >= st[0].Bytes/st[0].Chunks {
		t.Fatal("chunk của kênh chậm phải nhỏ hơn")
	}
}

func TestEqualLanesShareEvenly(t *testing.T) {
	s, _ := run(t, 12*1024*1024, nil, []float64{6e6, 6e6}, nil)
	st := s.Stats()
	share := float64(st[1].Bytes) / float64(st[0].Bytes+st[1].Bytes)
	if share < 0.35 || share > 0.65 {
		t.Fatalf("hai kênh bằng nhau nhưng chia %.0f%%", share*100)
	}
}

func TestLaneDies(t *testing.T) {
	_, got := run(t, 8*1024*1024, nil, []float64{2e7, 2e7, 2e7}, []int{0, 3, 1})
	wantOnce(t, got)
}

func TestIdleLaneDies(t *testing.T) {
	s := New(2)
	if n, first := s.LaneDown(1); n != 0 || !first {
		t.Fatal("kênh rảnh chết vẫn phải được ghi nhận")
	}
	if _, first := s.LaneDown(1); first {
		t.Fatal("chỉ báo chết một lần")
	}
	if _, ok := s.Next(1); ok {
		t.Fatal("kênh chết không được nhận việc")
	}
}

func TestWindowBlocksUntilAck(t *testing.T) {
	s := New(1)
	s.StartFile(0, 10*1024*1024, nil)
	a, _ := s.Next(0)
	s.Next(0)
	third := make(chan struct{})
	go func() { s.Next(0); close(third) }()
	select {
	case <-third:
		t.Fatal("kênh nhận chunk thứ 3 khi chưa có ACK")
	case <-time.After(100 * time.Millisecond):
	}
	s.Sent(0, a, time.Now())
	s.Ack(0, a, time.Now())
	select {
	case <-third:
	case <-time.After(time.Second):
		t.Fatal("có ACK rồi mà kênh vẫn chờ")
	}
}

func TestResume(t *testing.T) {
	size := int64(10*BlockSize + 5)
	_, got := run(t, size, []int64{10 * BlockSize, 2 * BlockSize, 3 * BlockSize, 7 * BlockSize}, []float64{5e7, 5e7}, nil)
	for i, n := range got {
		want := byte(0)
		if b := i / BlockSize; b == 2 || b == 3 || b == 7 || b == 10 {
			want = 1
		}
		if n != want {
			t.Fatalf("byte %d gửi %d lần, cần %d", i, n, want)
		}
	}
}

func TestExpired(t *testing.T) {
	s := New(2)
	s.StartFile(0, 1<<20, nil)
	c, _ := s.Next(0)
	now := time.Now()
	if len(s.Expired(now.Add(time.Hour), time.Second)) != 0 {
		t.Fatal("chunk chưa gửi thì chưa tính giờ")
	}
	s.Sent(0, c, now)
	if len(s.Expired(now.Add(time.Second), 2*time.Second)) != 0 {
		t.Fatal("chưa quá hạn")
	}
	if e := s.Expired(now.Add(3*time.Second), 2*time.Second); len(e) != 1 || e[0] != 0 {
		t.Fatalf("phải phát hiện kênh 0 quá hạn, được %v", e)
	}
}

func TestLateAckOfOldFileIgnored(t *testing.T) {
	s := New(1)
	s.StartFile(0, 100, nil)
	c, _ := s.Next(0)
	s.Sent(0, c, time.Now())
	if s.FinishFile() != 100 {
		t.Fatal("chunk chờ ACK phải được tính khi file xong")
	}
	s.StartFile(1, 100, nil)
	d, _ := s.Next(0)
	if s.Ack(0, c, time.Now()) {
		t.Fatal("ACK của file cũ không được tính cho file mới")
	}
	if d.File != 1 {
		t.Fatal("sai số thứ tự file")
	}
}

func TestPackets(t *testing.T) {
	c := Chunk{7, 5 * BlockSize, 3}
	got, data, err := UnpackData(PackData(c, []byte("abc")))
	if err != nil || got != c || string(data) != "abc" {
		t.Fatal(got, data, err)
	}
	if a, err := UnpackAck(PackAck(c)); err != nil || a != c {
		t.Fatal(a, err)
	}
	if _, _, err := UnpackData(make([]byte, 12)); err == nil {
		t.Fatal("gói rỗng phải báo lỗi")
	}
	if _, err := UnpackAck([]byte{1}); err == nil {
		t.Fatal("gói thăm dò không phải ACK")
	}
}
