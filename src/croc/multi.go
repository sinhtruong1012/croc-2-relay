package croc

// multi.go: gửi một file qua nhiều relay cùng lúc.
//
//  1. Relay A giới thiệu các relay khác trong banner (cờ --peers).
//  2. Hai bên mở kênh tới mọi relay rồi báo cho nhau kênh nào mở được.
//  3. Dữ liệu: kênh nào rảnh thì lấy chunk từ hàng đợi chung (package
//     scheduler). Bên nhận ghi xong mới gửi ACK về trên đúng kênh đó.
//  4. Điều khiển: mỗi tin được gửi qua TẤT CẢ relay, bên kia bỏ bản trùng. Vì
//     vậy relay nào chết, kể cả relay A, thì phiên gửi vẫn tiếp tục.
//
// Relay A không khai --peers thì không dòng nào ở đây chạy, croc chạy như gốc.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/schollz/croc/v10/src/comm"
	"github.com/schollz/croc/v10/src/compress"
	"github.com/schollz/croc/v10/src/crypt"
	"github.com/schollz/croc/v10/src/message"
	"github.com/schollz/croc/v10/src/models"
	"github.com/schollz/croc/v10/src/scheduler"
	"github.com/schollz/croc/v10/src/tcp"
	log "github.com/schollz/logger"
)

// Để là biến chứ không phải hằng để test đặt ngắn lại được.
var (
	connectTimeout = 5 * time.Second  // chờ nối tới một relay bạn
	ackTimeout     = 15 * time.Second // quá hạn này không có ACK thì coi kênh đã chết
	aliveEvery     = 2 * time.Second  // nhịp báo "còn sống" trên kênh điều khiển
	aliveTimeout   = 10 * time.Second // quá hạn này không nghe gì thì coi relay đã chết
	controlTimeout = 3 * time.Second  // chờ gửi xong một tin điều khiển
)

var errAllRelaysLost = errors.New("lost connection to every relay")

// maxPeers giới hạn số relay bạn, để một relay lạ không bắt máy người dùng mở
// quá nhiều kết nối.
const maxPeers = 3

// ---------- 1. Relay giới thiệu relay khác ----------

// parseBanner tách "9010,9011;peers=B:9109" thành cổng dữ liệu và relay bạn.
func parseBanner(banner string) (ports, peers []string) {
	head, tail, _ := strings.Cut(banner, tcp.PeersMark)
	return strings.Split(head, ","), splitPeers(tail)
}

func splitPeers(s string) (peers []string) {
	seen := map[string]bool{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(p); err != nil {
			p = net.JoinHostPort(strings.Trim(p, "[]"), models.DEFAULT_PORT)
		}
		if !seen[p] && len(peers) < maxPeers {
			seen[p] = true
			peers = append(peers, p)
		}
	}
	return
}

// CheckPeers kiểm tra giá trị cờ --peers trước khi relay chạy.
func CheckPeers(s string) error {
	n := 0
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n++
		if strings.ContainsAny(p, " |;/") {
			return fmt.Errorf("bad address in --peers: %q (want host:port)", p)
		}
	}
	if n > maxPeers {
		return fmt.Errorf("--peers accepts at most %d relays", maxPeers)
	}
	return nil
}

// ---------- 2. Mở kênh tới mọi relay ----------

// laneConn là một kênh dữ liệu.
type laneConn struct {
	id    string // tên giống nhau ở hai bên, ví dụ "peer1-3"
	relay int    // relay nào, 0 là relay A
	conn  *comm.Comm
}

// control là kênh điều khiển qua một relay.
type control struct {
	conn     *comm.Comm
	mu       sync.Mutex // mỗi lúc chỉ một tin được ghi
	stateMu  sync.Mutex
	dead     bool
	lastSeen time.Time
}

type relayLinks struct {
	names    []string   // địa chỉ từng relay
	controls []*control // nil nếu không nối được
	lanes    []laneConn
}

// dial nối tới một phòng trên relay, có hạn chờ cho CẢ quá trình bắt tay. Hàm
// gốc chỉ có hạn chờ lúc nối, nên relay bị treo sẽ làm croc đứng theo.
func dial(address, password, room string) (*comm.Comm, string, error) {
	type result struct {
		conn   *comm.Comm
		banner string
		err    error
	}
	ch := make(chan result, 1)
	go func() {
		conn, banner, _, err := tcp.ConnectToTCPServer(address, password, room, connectTimeout)
		ch <- result{conn, banner, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil && r.conn != nil {
			r.conn.Close()
		}
		return r.conn, r.banner, r.err
	case <-time.After(connectTimeout):
		go func() {
			if r := <-ch; r.conn != nil {
				r.conn.Close()
			}
		}()
		return nil, "", fmt.Errorf("timeout connecting to %s", address)
	}
}

// connectRelays mở kênh tới relay A và mọi relay bạn cùng lúc. Relay nào không
// nối được thì bỏ qua, không dừng chương trình như croc gốc.
func (c *Client) connectRelays() {
	n := 1 + len(c.peers)
	l := &relayLinks{
		names:    append([]string{c.Options.RelayAddress}, c.peers...),
		controls: make([]*control, n),
	}
	l.controls[0] = &control{conn: c.conn[0]}
	lanes := make([][]laneConn, n)

	openLanes := func(r int, address string, ports []string, prefix string) {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			host = address
		}
		found := make([]*comm.Comm, len(ports))
		var wg sync.WaitGroup
		for j, port := range ports {
			wg.Add(1)
			go func() {
				defer wg.Done()
				room := fmt.Sprintf("%s-%s%d", c.Options.RoomName, prefix, j)
				conn, _, err := dial(net.JoinHostPort(host, port), c.Options.RelayPassword, room)
				if err != nil {
					log.Debugf("relay %s port %s: %v", address, port, err)
					return
				}
				found[j] = conn
			}()
		}
		wg.Wait()
		for j, conn := range found {
			if conn != nil {
				lanes[r] = append(lanes[r], laneConn{fmt.Sprintf("%s%d", prefix, j), r, conn})
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(n)
	go func() {
		defer wg.Done()
		openLanes(0, c.Options.RelayAddress, c.Options.RelayPorts, "")
	}()
	for i, peer := range c.peers {
		go func() {
			defer wg.Done()
			prefix := fmt.Sprintf("peer%d-", i+1)
			// Cổng đầu của relay bạn cho hai thứ: kênh điều khiển dự phòng, và
			// banner chứa các cổng dữ liệu của nó.
			conn, banner, err := dial(peer, c.Options.RelayPassword, c.Options.RoomName+"-"+prefix+"control")
			if err != nil {
				log.Debugf("skipping relay %s: %v", peer, err)
				return
			}
			l.controls[i+1] = &control{conn: conn}
			ports, _ := parseBanner(banner)
			if c.Options.NoMultiplexing {
				ports = ports[:1]
			}
			openLanes(i+1, peer, ports, prefix)
		}()
	}
	wg.Wait()
	for _, some := range lanes {
		l.lanes = append(l.lanes, some...)
	}
	c.links = l
}

// offer là danh sách những gì một bên mở được, gửi cho bên kia.
type offer struct {
	Peers    []string // danh sách relay bạn mà bên này nhận được
	Controls []int    // các relay có kênh điều khiển
	Lanes    []string // tên các kênh dữ liệu
}

func (c *Client) offerLanes() []byte {
	if c.links == nil {
		return nil
	}
	o := offer{Peers: c.peers}
	for r, k := range c.links.controls {
		if k != nil {
			o.Controls = append(o.Controls, r)
		}
	}
	for _, l := range c.links.lanes {
		o.Lanes = append(o.Lanes, l.id)
	}
	b, _ := json.Marshal(o)
	return b
}

// agreeLanes giữ lại những kênh mà CẢ HAI bên đều mở được, đóng phần còn lại,
// rồi bật chế độ nhiều relay.
func (c *Client) agreeLanes(theirs []byte) error {
	if c.links == nil || c.multi != nil {
		return nil
	}
	l := c.links
	var o offer
	if len(theirs) == 0 || json.Unmarshal(theirs, &o) != nil || strings.Join(o.Peers, ",") != strings.Join(c.peers, ",") {
		// Bên kia là croc cũ, không hiểu nhiều relay: quay về cách gốc qua A.
		return c.fallbackToOneRelay()
	}
	hasLane, hasControl := map[string]bool{}, map[int]bool{}
	for _, id := range o.Lanes {
		hasLane[id] = true
	}
	for _, r := range o.Controls {
		hasControl[r] = true
	}
	var lanes []laneConn
	for _, lane := range l.lanes {
		if hasLane[lane.id] {
			lanes = append(lanes, lane)
		} else {
			lane.conn.Close()
		}
	}
	for r, k := range l.controls {
		if k != nil && r > 0 && !hasControl[r] {
			k.conn.Close()
			l.controls[r] = nil
		}
	}
	if len(lanes) == 0 {
		return fmt.Errorf("no data channel could be opened on any relay")
	}
	l.lanes = lanes
	c.startMulti()
	return nil
}

func (c *Client) fallbackToOneRelay() error {
	log.Debug("peer does not support several relays, using the first one only")
	for r, k := range c.links.controls {
		if r > 0 && k != nil {
			k.conn.Close()
		}
	}
	for _, lane := range c.links.lanes {
		var j int
		if _, err := fmt.Sscanf(lane.id, "%d", &j); lane.relay != 0 || err != nil {
			lane.conn.Close()
			continue
		}
		c.conn[j+1] = lane.conn
	}
	c.links = nil
	for j := range c.Options.RelayPorts {
		if c.conn[j+1] == nil {
			return fmt.Errorf("could not connect to port %s of %s", c.Options.RelayPorts[j], c.Options.RelayAddress)
		}
	}
	if !c.Options.IsSender {
		for j := range c.Options.RelayPorts {
			go c.receiveData(j)
		}
	}
	return nil
}

// ---------- Trạng thái chung ----------

type multi struct {
	links *relayLinks
	inbox chan inbound  // tin điều khiển từ mọi relay đổ về đây
	done  chan struct{} // đóng khi phiên gửi kết thúc
	// ending = true khi đã có tin "xong" hoặc "lỗi": từ lúc đó bên kia đóng kết
	// nối là chuyện bình thường, không phải relay chết.
	ending atomic.Bool
	once   sync.Once

	seqMu   sync.Mutex
	sendSeq uint64 // số thứ tự tin gửi đi gần nhất
	recvMu  sync.Mutex
	recvSeq uint64 // số thứ tự tin nhận gần nhất

	lostMu sync.Mutex
	lost   map[int]bool // relay đã báo mất cho người dùng

	// bên gửi
	sched  *scheduler.Scheduler
	fileMu sync.Mutex
	file   *os.File
	fileNo uint32
	table  sync.Once

	// bên nhận
	rx struct {
		sync.Mutex
		file   *os.File // nil khi không có file nào đang nhận
		no     uint32
		size   int64
		need   int64 // số byte còn thiếu, chunk trùng không được trừ
		blocks []bool
	}
}

type inbound struct {
	data []byte
	err  error
}

func (c *Client) startMulti() {
	m := &multi{
		links: c.links,
		inbox: make(chan inbound, 64),
		done:  make(chan struct{}),
		lost:  map[int]bool{},
	}
	c.multi = m
	for r, k := range m.links.controls {
		if k != nil {
			k.lastSeen = time.Now()
			go c.readControl(r, k)
		}
	}
	if c.Options.IsSender {
		m.sched = scheduler.New(len(m.links.lanes))
		for i := range m.links.lanes {
			go c.sendLane(i)
			go c.readAcks(i)
		}
	} else {
		for i := range m.links.lanes {
			go c.receiveLane(i)
		}
	}
	go c.watch()
	log.Debugf("using %d data channels over relays %v", len(m.links.lanes), m.links.names)
}

func (c *Client) stopMulti() {
	m := c.multi
	if m == nil {
		return
	}
	m.once.Do(func() {
		close(m.done)
		if m.sched != nil {
			m.sched.Stop()
		}
		for _, k := range m.links.controls {
			if k != nil && k.kill() {
				k.conn.Close()
			}
		}
		for _, l := range m.links.lanes {
			l.conn.Connection().Close()
		}
		m.fileMu.Lock()
		if m.file != nil {
			m.file.Close()
			m.file = nil
		}
		m.fileMu.Unlock()
	})
}

func (m *multi) stopped() bool {
	select {
	case <-m.done:
		return true
	default:
		return false
	}
}

// push đưa một tin hoặc một lỗi về vòng lặp chính (transfer).
func (m *multi) push(in inbound) {
	select {
	case m.inbox <- in:
	case <-m.done:
	}
}

// ---------- 3. Kênh điều khiển trên mọi relay ----------

// kill đánh dấu kênh điều khiển đã chết, trả về true ở lần đầu tiên.
func (k *control) kill() bool {
	k.stateMu.Lock()
	defer k.stateMu.Unlock()
	if k.dead {
		return false
	}
	k.dead = true
	return true
}

func (k *control) alive() bool {
	k.stateMu.Lock()
	defer k.stateMu.Unlock()
	return !k.dead
}

// sendControl gửi một tin điều khiển. Dùng nhiều relay thì tin đi qua mọi relay
// còn sống; chỉ báo lỗi khi không relay nào nhận.
func (c *Client) sendControl(msg message.Message) error {
	m := c.multi
	if m == nil {
		return message.Send(c.conn[0], c.Key, msg)
	}
	if msg.Type == message.TypeFinished || msg.Type == message.TypeError {
		m.ending.Store(true)
	}
	m.seqMu.Lock()
	defer m.seqMu.Unlock() // giữ khóa để mọi relay chở tin theo cùng thứ tự
	m.sendSeq++
	msg.Seq = m.sendSeq
	results := make(chan bool, len(m.links.controls))
	waiting := 0
	for r, k := range m.links.controls {
		if k == nil || !k.alive() {
			continue
		}
		waiting++
		go func() { results <- c.writeControl(r, k, msg) }()
	}
	sent := false
	timeout := time.After(controlTimeout)
	for ; waiting > 0; waiting-- {
		select {
		case ok := <-results:
			sent = sent || ok
		case <-timeout:
			waiting = 1
		}
	}
	if !sent {
		return errAllRelaysLost
	}
	return nil
}

func (c *Client) writeControl(r int, k *control, msg message.Message) bool {
	b, err := message.Encode(c.Key, msg)
	if err != nil {
		return false
	}
	// Relay bị treo có thể làm lệnh ghi đứng mãi; đóng kết nối để gỡ ra.
	timer := time.AfterFunc(controlTimeout, func() { c.controlDown(r, k, fmt.Errorf("write timeout")) })
	defer timer.Stop()
	k.mu.Lock()
	defer k.mu.Unlock()
	if err = k.conn.Send(b); err != nil {
		c.controlDown(r, k, err)
		return false
	}
	return true
}

// controlDown: kênh điều khiển qua relay r hỏng thì bỏ luôn các kênh dữ liệu
// của relay đó. Mọi relay đều mất thì báo lỗi, không treo.
func (c *Client) controlDown(r int, k *control, cause error) {
	m := c.multi
	if m == nil || m.stopped() || !k.kill() {
		return
	}
	k.conn.Close()
	log.Debugf("control channel over %s lost: %v", m.links.names[r], cause)
	for i, l := range m.links.lanes {
		if l.relay == r {
			c.laneDown(i, cause)
		}
	}
	c.warnRelayLost(r)
	for _, other := range m.links.controls {
		if other != nil && other.alive() {
			return
		}
	}
	go m.push(inbound{err: errAllRelaysLost})
}

func (c *Client) warnRelayLost(r int) {
	m := c.multi
	m.lostMu.Lock()
	seen := m.lost[r]
	m.lost[r] = true
	m.lostMu.Unlock()
	if seen || m.stopped() || m.ending.Load() {
		return
	}
	next := "no relay left"
	for _, k := range m.links.controls {
		if k != nil && k.alive() {
			next = "continuing with the remaining relays"
		}
	}
	fmt.Fprintf(os.Stderr, "\nrelay %s lost, %s\n", m.links.names[r], next)
}

// readControl đọc tin từ một relay, bỏ bản trùng rồi chuyển cho transfer.
func (c *Client) readControl(r int, k *control) {
	m := c.multi
	for {
		data, err := k.conn.Receive()
		if err != nil {
			c.controlDown(r, k, err)
			return
		}
		k.stateMu.Lock()
		k.lastSeen = time.Now()
		k.stateMu.Unlock()
		if len(data) == 1 && data[0] == 1 {
			continue // relay thăm dò kết nối
		}
		msg, err := message.Decode(c.Key, data)
		if err != nil {
			log.Debugf("ignoring bad control message from %s: %v", m.links.names[r], err)
			continue
		}
		if msg.Type == message.TypeAlive {
			continue
		}
		if msg.Type == message.TypeFinished || msg.Type == message.TypeError {
			m.ending.Store(true)
		}
		// Mỗi relay chở đủ mọi tin theo đúng thứ tự, nên tin có số không lớn hơn
		// số đã nhận chắc chắn là bản trùng.
		m.recvMu.Lock()
		duplicate := msg.Seq != 0 && msg.Seq <= m.recvSeq
		if !duplicate {
			m.recvSeq = max(m.recvSeq, msg.Seq)
			// push trong lúc giữ khóa để hai relay không đảo thứ tự tin
			m.push(inbound{data: data})
		}
		m.recvMu.Unlock()
	}
}

// receiveControl thay cho c.conn[0].Receive() của croc gốc.
func (c *Client) receiveControl() ([]byte, error) {
	m := c.multi
	if m == nil {
		return c.conn[0].Receive()
	}
	select {
	case in := <-m.inbox:
		return in.data, in.err
	case <-c.stop.ctx.Done():
		return nil, c.stop.ctx.Err()
	}
}

// watch chạy ngầm: báo "còn sống" đều đặn, và tìm relay đã im lặng quá lâu.
// Relay bị rút mạng hoặc bị treo không báo lỗi gì, chỉ hạn chờ mới phát hiện.
func (c *Client) watch() {
	m := c.multi
	ticker := time.NewTicker(aliveEvery / 4)
	defer ticker.Stop()
	lastPing := time.Now()
	for {
		select {
		case <-m.done:
			return
		case now := <-ticker.C:
			ping := now.Sub(lastPing) >= aliveEvery
			if ping {
				lastPing = now
			}
			for r, k := range m.links.controls {
				if k == nil || !k.alive() {
					continue
				}
				k.stateMu.Lock()
				silent := now.Sub(k.lastSeen)
				k.stateMu.Unlock()
				if silent > aliveTimeout {
					c.controlDown(r, k, fmt.Errorf("silent for %s", silent.Round(time.Second)))
				} else if ping {
					go c.writeControl(r, k, message.Message{Type: message.TypeAlive})
				}
			}
			if m.sched != nil {
				for _, i := range m.sched.Expired(now, ackTimeout) {
					c.laneDown(i, fmt.Errorf("no acknowledgement for %s", ackTimeout))
				}
			}
		}
	}
}

// ---------- 4. Bên gửi ----------

func (c *Client) startSendFile() {
	m := c.multi
	no := uint32(c.FilesToTransferCurrentNum)
	m.fileMu.Lock()
	if m.file != nil {
		m.file.Close()
	}
	m.file, m.fileNo = c.fread, no
	m.fileMu.Unlock()
	m.sched.StartFile(no, c.FilesToTransfer[no].Size, c.CurrentFileChunks)
}

func (c *Client) finishSendFile() {
	if m := c.multi; m != nil {
		c.bar.Add64(m.sched.FinishFile())
	}
}

// readChunk đọc chunk từ file. ok=false nếu chương trình đã sang file khác.
func (m *multi) readChunk(k scheduler.Chunk) (data []byte, ok bool, err error) {
	m.fileMu.Lock()
	defer m.fileMu.Unlock()
	if m.file == nil || m.fileNo != k.File {
		return nil, false, nil
	}
	data = make([]byte, k.Len)
	if n, err := m.file.ReadAt(data, k.Offset); n != k.Len {
		return nil, false, fmt.Errorf("could not read %s: %w", m.file.Name(), err)
	}
	return data, true, nil
}

// sendLane là vòng đời của một kênh gửi: lấy việc, đọc file, nén, mã hóa, gửi.
func (c *Client) sendLane(i int) {
	m := c.multi
	for {
		k, ok := m.sched.Next(i)
		if !ok {
			return
		}
		data, ok, err := m.readChunk(k)
		if err != nil {
			m.push(inbound{err: err})
			return
		}
		if !ok {
			continue
		}
		packet := scheduler.PackData(k, data)
		if !c.Options.NoCompress {
			packet = compress.Compress(packet)
		}
		if packet, err = crypt.Encrypt(packet, c.Key); err != nil {
			m.push(inbound{err: err})
			return
		}
		c.throttleUpload(k.Len)
		if !m.sched.Sent(i, k, time.Now()) {
			continue // kênh chết hoặc file đã xong trong lúc chuẩn bị
		}
		if err = m.links.lanes[i].conn.Send(packet); err != nil {
			c.laneDown(i, err)
			return
		}
	}
}

// throttleUpload giữ đúng giới hạn --throttleUpload, chia nhỏ vì bộ giới hạn
// không nhận số lớn hơn mức burst.
func (c *Client) throttleUpload(n int) {
	if c.limiter == nil {
		return
	}
	for n > 0 {
		step := min(n, c.limiter.Burst())
		time.Sleep(c.limiter.ReserveN(time.Now(), step).Delay())
		n -= step
	}
}

// readAcks đọc ACK mà bên nhận gửi về trên kênh i.
func (c *Client) readAcks(i int) {
	m := c.multi
	for {
		data, err := m.links.lanes[i].conn.Receive()
		if err != nil {
			c.laneDown(i, err)
			return
		}
		if len(data) == 1 {
			continue // relay thăm dò kết nối
		}
		if data, err = crypt.Decrypt(data, c.Key); err != nil {
			continue
		}
		if k, err := scheduler.UnpackAck(data); err == nil && m.sched.Ack(i, k, time.Now()) {
			c.bar.Add(k.Len)
		}
	}
}

// laneDown: kênh i chết. Bên gửi trả chunk chưa có ACK về hàng đợi.
func (c *Client) laneDown(i int, cause error) {
	m := c.multi
	if m.stopped() {
		return
	}
	lane := m.links.lanes[i]
	lane.conn.Connection().Close()
	if m.sched == nil {
		return
	}
	returned, first := m.sched.LaneDown(i)
	if !first {
		return
	}
	log.Debugf("data channel %s lost (%v), %d chunk(s) go back to the queue", lane.id, cause, returned)
	var same, all []int
	for j, l := range m.links.lanes {
		all = append(all, j)
		if l.relay == lane.relay {
			same = append(same, j)
		}
	}
	if m.sched.Alive(same...) == 0 {
		c.warnRelayLost(lane.relay)
	}
	if m.sched.Alive(all...) == 0 {
		go m.push(inbound{err: errAllRelaysLost})
	}
}

// printRelayTable in mỗi relay chở bao nhiêu, sau khi gửi xong.
func (c *Client) printRelayTable() {
	m := c.multi
	if m == nil || m.sched == nil || c.Options.Quiet || c.Options.SendingText {
		return
	}
	m.table.Do(func() {
		total := int64(0)
		sum := make([]scheduler.Stat, len(m.links.names))
		used, dead := make([]int, len(sum)), make([]int, len(sum))
		for i, s := range m.sched.Stats() {
			r := m.links.lanes[i].relay
			sum[r].Bytes += s.Bytes
			sum[r].Chunks += s.Chunks
			total += s.Bytes
			used[r]++
			if s.Dead {
				dead[r]++
			}
		}
		fmt.Fprintf(os.Stderr, "\n%-24s %5s %11s %7s %11s  %s\n", "relay", "lanes", "sent", "share", "avg chunk", "status")
		for r, name := range m.links.names {
			share, avg, status := 0.0, 0.0, "ok"
			if total > 0 {
				share = 100 * float64(sum[r].Bytes) / float64(total)
			}
			if sum[r].Chunks > 0 {
				avg = float64(sum[r].Bytes) / float64(sum[r].Chunks) / 1024
			}
			if used[r] == 0 {
				status = "not used"
			} else if dead[r] == used[r] {
				status = "lost"
			}
			fmt.Fprintf(os.Stderr, "%-24s %5d %8.1f MB %6.1f%% %8.0f KB  %s\n", name, used[r], float64(sum[r].Bytes)/1e6, share, avg, status)
		}
	})
}

// ---------- 5. Bên nhận ----------

// startReceiveFile chuẩn bị nhận file hiện tại, gọi trước khi báo "sẵn sàng".
func (c *Client) startReceiveFile() {
	m := c.multi
	if m == nil {
		return
	}
	size := c.FilesToTransfer[c.FilesToTransferCurrentNum].Size
	rx := &m.rx
	rx.Lock()
	defer rx.Unlock()
	rx.file, rx.no, rx.size = c.CurrentFile, uint32(c.FilesToTransferCurrentNum), size
	rx.blocks = make([]bool, (size+scheduler.BlockSize-1)/scheduler.BlockSize)
	rx.need = size
	if len(c.CurrentFileChunks) > 0 {
		// gửi tiếp file dở: chỉ những khối trong danh sách là còn thiếu
		rx.need = 0
		for b := range rx.blocks {
			rx.blocks[b] = true
		}
		for _, pos := range c.CurrentFileChunks {
			if b := pos / scheduler.BlockSize; pos >= 0 && pos < size && rx.blocks[b] {
				rx.blocks[b] = false
				rx.need += min(scheduler.BlockSize, size-b*scheduler.BlockSize)
			}
		}
	}
}

// receiveLane nhận chunk trên kênh i, ghi vào file rồi gửi ACK.
func (c *Client) receiveLane(i int) {
	m := c.multi
	lane := m.links.lanes[i]
	for {
		data, err := lane.conn.Receive()
		if err != nil {
			c.laneDown(i, err)
			return
		}
		if len(data) == 1 {
			continue // relay thăm dò kết nối
		}
		if data, err = crypt.Decrypt(data, c.Key); err != nil {
			c.laneDown(i, err)
			return
		}
		if !c.Options.NoCompress {
			data = compress.Decompress(data)
		}
		k, body, err := scheduler.UnpackData(data)
		if err != nil {
			continue
		}
		finished, err := c.writeChunk(k, body)
		if err != nil {
			m.push(inbound{err: err})
			return
		}
		// Luôn gửi ACK, kể cả chunk trùng: ACK lần trước có thể đã mất cùng
		// relay chết. Lúc này không giữ khóa nào nên kênh chậm không cản kênh khác.
		ack, err := crypt.Encrypt(scheduler.PackAck(k), c.Key)
		if err == nil {
			err = lane.conn.Send(ack)
		}
		if finished {
			c.fileReceived()
		}
		if err != nil {
			c.laneDown(i, err)
			return
		}
	}
}

// writeChunk ghi chunk vào đúng vị trí và cho biết file đã đủ chưa. Chunk trùng
// hoặc chunk của file trước tới muộn thì bỏ qua.
func (c *Client) writeChunk(k scheduler.Chunk, body []byte) (finished bool, err error) {
	rx := &c.multi.rx
	rx.Lock()
	defer rx.Unlock()
	if rx.file == nil || rx.no != k.File {
		return false, nil
	}
	if k.Offset%scheduler.BlockSize != 0 || k.Offset+int64(k.Len) > rx.size {
		return false, fmt.Errorf("received a chunk outside of the file")
	}
	fresh := int64(0)
	for off := k.Offset; off < k.Offset+int64(k.Len); off += scheduler.BlockSize {
		if !rx.blocks[off/scheduler.BlockSize] {
			fresh += min(scheduler.BlockSize, k.Offset+int64(k.Len)-off)
		}
	}
	if fresh == 0 {
		return false, nil
	}
	if _, err = rx.file.WriteAt(body, k.Offset); err != nil {
		return false, fmt.Errorf("could not write %s: %w", rx.file.Name(), err)
	}
	for off := k.Offset; off < k.Offset+int64(k.Len); off += scheduler.BlockSize {
		rx.blocks[off/scheduler.BlockSize] = true
	}
	c.bar.Add64(fresh)
	rx.need -= fresh
	if rx.need > 0 {
		return false, nil
	}
	err = rx.file.Close()
	rx.file = nil
	return err == nil, err
}

// fileReceived chạy khi đã đủ file, giống đoạn cuối của receiveData gốc.
func (c *Client) fileReceived() {
	c.mutex.Lock()
	c.CurrentFileIsClosed = true
	c.mutex.Unlock()
	if c.Options.Stdout || c.Options.SendingText {
		info := c.FilesToTransfer[c.FilesToTransferCurrentNum]
		b, _ := os.ReadFile(path.Join(info.FolderRemote, info.Name))
		fmt.Print(string(b))
	}
	if err := c.sendControl(message.Message{Type: message.TypeCloseSender}); err != nil {
		c.multi.push(inbound{err: err})
	}
}
