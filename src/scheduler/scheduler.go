// Package scheduler là bộ chia việc của bên gửi khi truyền qua nhiều relay.
//
// Ý tưởng: phần file chưa gửi nằm trong MỘT hàng đợi chung. Mỗi kênh (lane)
// rảnh thì tự tới lấy việc, nên relay nhanh tự nhận nhiều hơn, không ai phải
// tính trước tỉ lệ. Kênh chết thì phần nó đang giữ quay lại đầu hàng đợi.
//
// Package này không biết gì về mạng hay croc, nên test riêng được.
package scheduler

import (
	"sort"
	"sync"
	"time"
)

const (
	// BlockSize là đơn vị nhỏ nhất (32 KB), trùng với bước croc gốc dùng để
	// tìm phần còn thiếu khi gửi tiếp file dở.
	BlockSize = 32 * 1024
	// MaxChunk giới hạn cỡ chunk. Croc chỉ chờ 10 giây để đọc xong một gói
	// (comm.go), nên chunk quá to trên đường chậm sẽ làm đứt kênh.
	MaxChunk = 1024 * 1024
	// firstChunk là cỡ chunk đầu tiên, khi chưa đo được tốc độ.
	firstChunk = 2 * BlockSize
	// targetTime: chọn cỡ chunk sao cho mỗi chunk mất khoảng nửa giây.
	targetTime = 0.5
	// Window là số chunk tối đa một kênh được gửi mà chưa có ACK.
	Window = 2
	// keepOld: tốc độ mới = 0,7 x số cũ + 0,3 x số vừa đo.
	keepOld = 0.7
)

// Chunk là một mẩu của file.
type Chunk struct {
	File   uint32 // số thứ tự file
	Offset int64  // vị trí bắt đầu trong file
	Len    int    // độ dài
}

// flight là một chunk đã giao cho kênh nhưng chưa có ACK.
type flight struct {
	chunk  Chunk
	sentAt time.Time // bằng 0 khi còn đang nén/mã hóa, chưa gửi
}

// segment là một đoạn [from, to) của file còn phải gửi.
type segment struct{ from, to int64 }

type lane struct {
	dead     bool
	rate     float64 // byte/giây, 0 = chưa đo
	lastSize int64
	lastAck  time.Time
	flights  []flight
	bytes    int64 // số byte đã tới người nhận qua kênh này
	chunks   int64
}

// Scheduler dùng chung cho mọi kênh trong suốt phiên gửi.
type Scheduler struct {
	mu      sync.Mutex
	cond    *sync.Cond // đánh thức các kênh đang chờ việc
	lanes   []*lane
	file    uint32
	todo    []segment // hàng đợi
	stopped bool
}

// New tạo bộ chia việc cho n kênh.
func New(n int) *Scheduler {
	s := &Scheduler{}
	s.cond = sync.NewCond(&s.mu)
	for i := 0; i < n; i++ {
		s.lanes = append(s.lanes, &lane{})
	}
	return s
}

// StartFile đưa một file mới vào hàng đợi. missing là vị trí các khối 32 KB
// bên nhận còn thiếu; rỗng nghĩa là cần cả file.
func (s *Scheduler) StartFile(file uint32, size int64, missing []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finishLocked()
	s.file = file
	s.todo = segments(size, missing)
	s.cond.Broadcast()
}

// FinishFile được gọi khi bên nhận báo đã đủ file. ACK cuối có thể tới sau
// tin này, nên các chunk còn chờ ACK được tính là đã tới. Trả về số byte đó.
func (s *Scheduler) FinishFile() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishLocked()
}

func (s *Scheduler) finishLocked() (credited int64) {
	for _, l := range s.lanes {
		for _, f := range l.flights {
			if !f.sentAt.IsZero() {
				l.bytes += int64(f.chunk.Len)
				l.chunks++
				credited += int64(f.chunk.Len)
			}
		}
		l.flights = nil
	}
	s.todo = nil
	return
}

// segments gộp các khối còn thiếu nằm liền nhau thành từng đoạn.
func segments(size int64, missing []int64) (out []segment) {
	if len(missing) == 0 {
		if size > 0 {
			out = append(out, segment{0, size})
		}
		return
	}
	pos := append([]int64(nil), missing...)
	sort.Slice(pos, func(i, j int) bool { return pos[i] < pos[j] })
	for _, p := range pos {
		if p < 0 || p >= size {
			continue
		}
		end := min(p+BlockSize, size)
		if n := len(out); n > 0 && out[n-1].to >= p {
			out[n-1].to = max(out[n-1].to, end)
		} else {
			out = append(out, segment{p, end})
		}
	}
	return
}

// Next giao việc cho kênh i. Hàm chờ khi tạm hết việc hoặc kênh đã đủ 2 chunk
// chưa có ACK. ok=false nghĩa là kênh chết hoặc phiên gửi đã dừng.
func (s *Scheduler) Next(i int) (c Chunk, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lanes[i]
	for {
		if s.stopped || l.dead {
			return Chunk{}, false
		}
		if len(l.flights) < Window && len(s.todo) > 0 {
			seg := &s.todo[0]
			n := min(l.nextSize(), seg.to-seg.from)
			c = Chunk{File: s.file, Offset: seg.from, Len: int(n)}
			seg.from += n
			if seg.from == seg.to {
				s.todo = s.todo[1:]
			}
			l.flights = append(l.flights, flight{chunk: c})
			return c, true
		}
		s.cond.Wait()
	}
}

// nextSize chọn cỡ chunk = tốc độ x 0,5 giây, tăng tối đa gấp đôi mỗi lần,
// nằm trong khoảng 32 KB - 1 MB và là bội số của 32 KB.
func (l *lane) nextSize() int64 {
	size := int64(firstChunk)
	if l.rate > 0 {
		size = int64(l.rate * targetTime)
		if l.lastSize > 0 {
			size = min(size, 2*l.lastSize)
		}
	}
	size = min(size, MaxChunk) / BlockSize * BlockSize
	size = max(size, BlockSize)
	l.lastSize = size
	return size
}

// Sent ghi lại thời điểm kênh bắt đầu gửi chunk, để đo tốc độ và tính hạn chờ.
// Trả về false nếu kênh đã chết hoặc chunk không còn cần nữa.
func (s *Scheduler) Sent(i int, c Chunk, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.lanes[i].flights {
		if s.lanes[i].flights[k].chunk == c {
			s.lanes[i].flights[k].sentAt = now
			return true
		}
	}
	return false
}

// Ack báo bên nhận đã ghi xong chunk. Trả về true nếu đây là ACK đang chờ.
func (s *Scheduler) Ack(i int, c Chunk, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lanes[i]
	for k, f := range l.flights {
		if f.chunk != c {
			continue
		}
		l.flights = append(l.flights[:k:k], l.flights[k+1:]...)
		// Chunk thứ hai phải xếp hàng sau chunk thứ nhất, nên chỉ tính giờ từ
		// lúc chunk trước xong. Không trừ đi thì kênh nào cũng bị đo chậm một nửa.
		from := f.sentAt
		if l.lastAck.After(from) {
			from = l.lastAck
		}
		sec := max(now.Sub(from).Seconds(), 0.001)
		sample := float64(c.Len) / sec
		if l.rate == 0 {
			l.rate = sample
		} else {
			l.rate = keepOld*l.rate + (1-keepOld)*sample
		}
		l.lastAck = now
		l.bytes += int64(c.Len)
		l.chunks++
		s.cond.Broadcast()
		return true
	}
	return false
}

// LaneDown đánh dấu kênh chết và trả các chunk chưa có ACK về ĐẦU hàng đợi.
// first=false nếu kênh đã được đánh dấu chết từ trước.
func (s *Scheduler) LaneDown(i int) (returned int, first bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.lanes[i]
	if l.dead {
		return 0, false
	}
	l.dead = true
	var back []segment
	for _, f := range l.flights {
		back = append(back, segment{f.chunk.Offset, f.chunk.Offset + int64(f.chunk.Len)})
	}
	s.todo = append(back, s.todo...)
	l.flights = nil
	s.cond.Broadcast()
	return len(back), true
}

// Expired trả về các kênh đã chờ ACK quá hạn. Relay bị rút mạng không gửi tín
// hiệu đóng kết nối, nên chỉ có cách này mới phát hiện được.
func (s *Scheduler) Expired(now time.Time, limit time.Duration) (out []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, l := range s.lanes {
		if l.dead || len(l.flights) == 0 || l.flights[0].sentAt.IsZero() {
			continue
		}
		from := l.flights[0].sentAt
		if l.lastAck.After(from) {
			from = l.lastAck
		}
		if now.Sub(from) > limit {
			out = append(out, i)
		}
	}
	return
}

// Alive đếm số kênh còn sống trong danh sách.
func (s *Scheduler) Alive(lanes ...int) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, i := range lanes {
		if !s.lanes[i].dead {
			n++
		}
	}
	return
}

// Stop kết thúc phiên gửi, mọi kênh đang chờ được thả ra.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	s.stopped = true
	s.cond.Broadcast()
	s.mu.Unlock()
}

// Stat là số liệu của một kênh, dùng để in bảng.
type Stat struct {
	Bytes, Chunks int64
	Dead          bool
}

// Stats trả về số liệu từng kênh.
func (s *Scheduler) Stats() []Stat {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Stat, len(s.lanes))
	for i, l := range s.lanes {
		out[i] = Stat{l.bytes, l.chunks, l.dead}
	}
	return out
}
