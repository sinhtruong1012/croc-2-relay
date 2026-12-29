# Croc gửi file qua hai relay

Sửa từ croc gốc v10.4.4. Người gửi và người nhận chỉ cần biết relay A, relay A tự giới thiệu relay B. Một file đi qua cả hai relay cùng lúc. Tắt relay nào giữa chừng, kể cả relay A, thì file vẫn tới đủ.

## Chạy thử trên một máy (Windows)

```powershell
go build -o croc.exe .

# Cửa sổ 1: relay B
.\croc.exe relay --host 127.0.0.3 --ports 9109,9110,9111,9112,9113

# Cửa sổ 2: relay A, giới thiệu relay B
.\croc.exe relay --host 127.0.0.2 --peers 127.0.0.3:9109

# Cửa sổ 3: bên gửi (giới hạn 5 MB/s để kịp tắt relay)
.\croc.exe --throttleUpload 5M --relay 127.0.0.2:9009 send --no-local test.bin

# Cửa sổ 4: bên nhận, đứng ở thư mục khác
C:\duong-dan\croc.exe --relay 127.0.0.2:9009 <mã>
```

Chạy trên nhiều máy thì bỏ `--host` và thay bằng IP thật của từng relay. Cả hai bên phải kết nối được tới cổng 9009-9013 của relay A và 9109-9113 của relay B.

## Code nằm ở đâu

| File | Nội dung |
| --- | --- |
| `src/scheduler/scheduler.go` | Hàng đợi chunk, đo tốc độ, chọn cỡ chunk |
| `src/scheduler/packet.go` | Định dạng gói dữ liệu và ACK |
| `src/croc/multi.go` | Mở kênh tới các relay, gửi, nhận, phát hiện relay chết |
| `src/tcp/tcp.go`, `src/cli/cli.go` | Relay báo relay bạn, cờ `--peers` |

Chỗ sửa trong file gốc có đánh dấu `[nhiều relay]`.

## Test tự động

```powershell
go test ./src/scheduler
go test -run "TestKillRelay|TestParseBanner" ./src/croc
```

## Giới hạn

Relay A phải sống lúc hai bên bắt đầu kết nối, vì lúc đó chưa ai biết địa chỉ relay B.
