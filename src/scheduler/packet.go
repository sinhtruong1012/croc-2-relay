package scheduler

import (
	"encoding/binary"
	"errors"
)

// Hai loại gói đi trên kênh dữ liệu, số ghi kiểu little-endian:
//
//	dữ liệu (gửi -> nhận): số thứ tự file (4) + offset (8) + nội dung
//	ACK     (nhận -> gửi): số thứ tự file (4) + offset (8) + độ dài (4)
//
// Croc gốc chỉ có offset. Phải thêm số thứ tự file vì chunk gửi lại có thể tới
// muộn, khi bên nhận đã sang file kế tiếp.
const (
	dataHeader = 12
	ackLen     = 16
)

var errPacket = errors.New("bad packet")

// PackData đóng gói một chunk.
func PackData(c Chunk, data []byte) []byte {
	b := make([]byte, dataHeader, dataHeader+len(data))
	binary.LittleEndian.PutUint32(b, c.File)
	binary.LittleEndian.PutUint64(b[4:], uint64(c.Offset))
	return append(b, data...)
}

// UnpackData đọc gói dữ liệu.
func UnpackData(b []byte) (c Chunk, data []byte, err error) {
	if len(b) <= dataHeader {
		return c, nil, errPacket
	}
	data = b[dataHeader:]
	c = Chunk{binary.LittleEndian.Uint32(b), int64(binary.LittleEndian.Uint64(b[4:])), len(data)}
	if c.Offset < 0 {
		return c, nil, errPacket
	}
	return
}

// PackAck đóng gói một ACK.
func PackAck(c Chunk) []byte {
	b := make([]byte, ackLen)
	binary.LittleEndian.PutUint32(b, c.File)
	binary.LittleEndian.PutUint64(b[4:], uint64(c.Offset))
	binary.LittleEndian.PutUint32(b[12:], uint32(c.Len))
	return b
}

// UnpackAck đọc một ACK.
func UnpackAck(b []byte) (c Chunk, err error) {
	if len(b) != ackLen {
		return c, errPacket
	}
	return Chunk{binary.LittleEndian.Uint32(b), int64(binary.LittleEndian.Uint64(b[4:])), int(binary.LittleEndian.Uint32(b[12:]))}, nil
}
