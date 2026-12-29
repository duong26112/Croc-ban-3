# Croc hai relay · ban-3

Bản này phát triển từ [Croc v10.4.4](https://github.com/schollz/croc/tree/v10.4.4), commit `27963c1272a191b0d4f261077a5c84cf3629ec5d`. Mục tiêu là truyền một tệp đồng thời qua hai relay và tiếp tục khi một relay ngừng hoạt động giữa phiên.

## Chạy thử trên Windows

Giải nén gói rồi mở bốn cửa sổ PowerShell trong thư mục có `croc.exe`. Có thể dùng sẵn bản Windows x64. Để tự biên dịch, dùng Go 1.25 trở lên và chạy `go build -o croc.exe .` từ thư mục có `go.mod`. Lần biên dịch đầu cần tải các thư viện Go.

**Cửa sổ 1 · Khởi động B**

```powershell
.\croc.exe relay --ports 9109,9110,9111,9112,9113
```

**Cửa sổ 2 · Khởi động A và khai báo địa chỉ B**

```powershell
.\croc.exe relay --peers 127.0.0.1:9109
```

**Cửa sổ 3 · Gửi tệp**

Đặt tệp `test.bin` cạnh `croc.exe`. Nếu chưa có tệp, đoạn lệnh sau tạo 200 MiB dữ liệu ngẫu nhiên và giữ nguyên tệp đã có.

```powershell
if (-not (Test-Path -LiteralPath .\test.bin)) {
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $file = [IO.File]::Open((Join-Path $PWD 'test.bin'), [IO.FileMode]::CreateNew)
    try {
        $buffer = New-Object byte[] 1048576
        1..200 | ForEach-Object {
            $rng.GetBytes($buffer)
            $file.Write($buffer, 0, $buffer.Length)
        }
    } finally {
        $file.Dispose()
        $rng.Dispose()
    }
}
.\croc.exe --relay 127.0.0.1:9009 send --no-local test.bin
```

Đọc mã ở dòng `Code is`. Luôn dùng `--no-local` trên máy gửi để tránh Croc tự chuyển sang relay cục bộ.

**Cửa sổ 4 · Nhận vào thư mục riêng**

```powershell
$code = Read-Host 'Nhap ma tu cua so 3'
$dest = 'nhan-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
New-Item -ItemType Directory -Path $dest | Out-Null
Push-Location $dest
try {
    ..\croc.exe --relay 127.0.0.1:9009 $code
} finally {
    Pop-Location
}
(Get-FileHash .\test.bin -Algorithm SHA256).Hash -eq (Get-FileHash "$dest\test.bin" -Algorithm SHA256).Hash
```

Nhấn Enter để chấp nhận nhận tệp. Kết quả `True` xác nhận hai mã SHA-256 giống nhau. Khi thử lại, chạy lại khối nhận để có thư mục mới. Nếu dùng hai máy, so sánh kết quả `Get-FileHash` trên từng máy.

## Trình diễn khi tắt relay

1. Đảm bảo A và B đều đang chạy. Ở cửa sổ 3 dùng lệnh bên dưới. Cờ `--throttleUpload` là cờ toàn cục nên đặt trước `send`.
2. Nhận bằng mã mới ở cửa sổ 4. Khi tiến độ khoảng 30%, nhấn Ctrl+C tại cửa sổ relay A. Để nguyên ba cửa sổ còn lại tới khi hoàn tất.
3. Khởi động lại A, mở phiên gửi mới và thử tắt B ở 30%. So sánh SHA-256 sau mỗi lần.
4. Để thử chế độ gốc, dừng A rồi chạy lại bằng `.\croc.exe relay`. Khi A không quảng bá B, Croc dùng giao thức gốc và không in bảng hai relay.

```powershell
.\croc.exe --relay 127.0.0.1:9009 --throttleUpload 5M send --no-local test.bin
```

## Cách hoạt động

- **Tìm relay** — A thêm `;peers=127.0.0.1:9109` vào danh sách cổng. Hai máy kết nối đến B rồi trao đổi các kênh mở được qua thông điệp `TypeExternalIP`. Chỉ các kênh trùng nhau trên hai máy mới tham gia. Mặc định A và B có bốn kênh dữ liệu mỗi relay.
- **Chia tải** — Mỗi kênh rảnh lấy một phần từ hàng đợi chung. Mỗi kênh có tối đa một phần đang chờ xác nhận. Kênh phản hồi sớm lấy việc tiếp sớm hơn. Thời gian đo từ lúc gửi tới lúc nhận ACK, loại trừ thời gian chờ do giới hạn tốc độ tải lên.
- **Điều chỉnh kích thước** — Bắt đầu ở 128 KiB. Sau mẫu đầu tiên, tốc độ ước tính bằng 70% giá trị cũ cộng 30% mẫu mới. Mục tiêu mỗi phần mất khoảng 120 ms. Cỡ phần được làm tròn theo bội 32 KiB trong khoảng 32 KiB đến 2 MiB, trừ phần cuối. Khi giới hạn tốc độ gửi, kích thước còn bị giới hạn theo ngân sách tải lên. Lúc gửi tiếp tệp dở, chỉ gộp các khối thiếu liền nhau.
- **Xác nhận và gửi lại** — Gói chứa loại, số tệp, vị trí và độ dài theo little-endian, sau đó là dữ liệu nếu có. Gói dữ liệu được nén nếu bật nén. Dữ liệu và ACK dùng mã hóa sẵn có của Croc. Máy nhận ghi đúng vị trí, đánh dấu từng khối 32 KiB rồi gửi ACK trên chính kênh đó. Mất kết nối hoặc quá 15 giây chưa nhận ACK thì máy gửi trả phần chưa xác nhận về hàng đợi. Nếu ACK bị mất sau khi ghi, lần gửi lại vẫn được xác nhận và không cộng trùng.
- **Điều khiển** — Sau bắt tay, hai đường cùng chuyển các tin điều khiển có số thứ tự. Máy nhận xử lý bản đầu tiên và bỏ bản trùng. Máy gửi chỉ phát `TypeCloseRecipient` sau khi đã nhận đủ ACK. Máy nhận đóng tệp và đối chiếu hàm băm do Croc chọn trước khi yêu cầu tệp tiếp theo. Script kiểm thử so sánh SHA-256 riêng.
- **Thống kê** — Bảng ở máy gửi tính số byte dữ liệu gốc đã được xác nhận, không tính tiêu đề, phần truyền lại chưa được ACK hay chi phí mã hóa. MB bằng 1.000.000 byte. Cột cuối là kích thước trung bình của các phần đã được xác nhận, tính theo KiB.

## Kiểm thử tự động

Cần Node.js 18 trở lên cho script tích hợp, không cần cài gói npm. Dừng hai relay chạy tay trước khi thử. Script tự mở các tiến trình trên địa chỉ loopback riêng, tạo dữ liệu trong thư mục tạm và dọn thư mục sau khi tất cả bài thử thành công. Hai ca tắt relay dùng `5M`. Ca làm chậm B dùng proxy giới hạn từng kênh tải lên khoảng 1 MiB/s. Thử riêng một ca bằng `node test-relays.cjs killA` hoặc `node test-relays.cjs slowB`.

```powershell
go test ./src/scheduler ./src/croc ./src/cli ./src/message ./src/tcp -run 'Test(Relay|RetryTail|ResumeAndFailure|Speed|Frames|Message|Resolve|ShouldExit|CrocReadme|CrocEmptyFolder|TCP$)' -count=1
node test-relays.cjs
```

## Phạm vi sử dụng

- Dùng bản này ở hai đầu khi bật `--peers`. Phải có A để bắt đầu phiên. Nếu B vắng từ đầu, chỉ A truyền dữ liệu. Khi không còn đường dữ liệu nào, phiên báo lỗi. Phiên đang chạy không tự kết nối lại relay vừa được bật lại.
- `127.0.0.1` chỉ dùng khi tất cả tiến trình ở cùng máy. Trên mạng LAN, thay địa chỉ A và B bằng IP mà cả hai máy truy cập được. Hai relay phải dùng cùng mật khẩu. Chỉ dùng relay A tin cậy vì A cung cấp địa chỉ B.
- Tệp rất nhỏ có thể vừa trong một phần nên chỉ cần một kênh. Tỉ lệ tải của tệp lớn thay đổi theo máy và mạng.
- Mã chính nằm trong `src/croc/relays.go`, `src/croc/relay_data.go` và `src/scheduler/`. Điểm tích hợp nằm trong `src/croc/croc.go`, `src/croc/ctx.go`, `src/cli/cli.go`, `src/tcp/tcp.go` và `src/message/message.go`.
