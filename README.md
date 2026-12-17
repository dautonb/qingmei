# Linh Bot GitHub — SandBase + TokenRouter

Bản chạy trên GitHub Actions, dùng:

- **Chat chính:** SandBase, model `deepseek/deepseek-v4.1-flash:free` qua `https://api.sandbase.ai/v1/chat/completions`.
- **Chat dự phòng:** TokenRouter, model `deepseek/deepseek-v4.1-flash-1214-free` qua `https://api.tokenrouter.com/v1/chat/completions`.
- **Voice và ảnh:** OpenRouter, không tham gia chuỗi dự phòng chat.
- **Bộ nhớ:** repo GitHub riêng tư qua `STATE_REPO` và `STATE_REPO_TOKEN` như các bản GitHub trước.

Không còn AgentRouter, DeepSeek trực tiếp, User-Agent giả lập hoặc `curl_cffi`.

## 1. Secrets cần tạo

Vào repo chạy bot → **Settings → Secrets and variables → Actions → New repository secret**:

| Secret | Bắt buộc | Nội dung |
|---|---:|---|
| `TELEGRAM_BOT_TOKEN` | Có | Token từ BotFather |
| `CHAT_ID` | Có | Telegram chat ID được phép dùng bot |
| `SANDBASE_API_KEY` | Có* | API key tạo tại https://www.sandbase.ai/ |
| `TOKENROUTER_API_KEY` | Có* | API key tạo tại https://www.tokenrouter.com/console/token |
| `STATE_REPO` | Có | Repo dữ liệu riêng tư, dạng `ten-github/linh-bot-data` |
| `STATE_REPO_TOKEN` | Có | Token có quyền Contents Read/Write cho repo dữ liệu |
| `OPENROUTER_API_KEY` | Không | Cần cho voice/ảnh; thiếu thì bot chỉ nhắn chữ |
| `STATE_FILE` | Không | Tên file state; để trống dùng `state.json` |
| `SYSTEM_PROMPT` | Không | Prompt nhân vật; để trống dùng mặc định |
| `STYLE_REMINDER` | Không | Lời nhắc phong cách |
| `PROACTIVE_INSTRUCTION` | Không | Chỉ dẫn tin nhắn chủ động |

`Có*` nghĩa là cần ít nhất một trong hai khóa chat. Nên tạo cả hai để có dự phòng. Nếu chỉ có một khóa, bot tự bỏ nhà cung cấp còn lại.

## 2. Cài lên GitHub

1. Giải nén ZIP và đè các file lên repo bot:
   - `bot.py`
   - `requirements.txt`
   - `.github/workflows/bot.yml`
   - `.gitignore`
2. Commit và push.
3. Nếu bot cũ đang chạy với cùng Telegram token, Cancel run cũ trước.
4. Mở **Actions → Linh Bot → Run workflow**.

Log khởi động đúng sẽ có:

```text
Chat: thứ tự nhà cung cấp = sandbase,tokenrouter
```

Khi SandBase lỗi và TokenRouter trả lời, log sẽ có `Đã trả lời bằng nhà cung cấp dự phòng: TokenRouter`.

## 3. Giữ lịch sử cũ

Bản này dùng lại định dạng `state.json` của các bản GitHub trước. Nếu giữ nguyên `STATE_REPO`, `STATE_REPO_TOKEN` và `STATE_FILE`, lịch sử trò chuyện được nạp tiếp tục. Không cần chuyển đổi dữ liệu.

## 4. Kiểm tra sau khi chạy

Trong Telegram:

- `/start`: kiểm tra phản hồi bot.
- `/llm`: xem model, nhà cung cấp đang tạm dừng và lỗi gần nhất.
- `/media`: xem trạng thái voice/ảnh.
- `/media test`: thử voice và ảnh nếu có OpenRouter key.
- `/voice`: bật/tắt voice.
- `/reset`: xóa lịch sử.

Nếu cả hai nhà cung cấp báo HTTP 401, kiểm tra lại API key. Nếu báo model không tồn tại, đối chiếu tên model trong dashboard của dịch vụ rồi sửa `SANDBASE_MODEL` hoặc `TOKENROUTER_MODEL` trong workflow. Hai endpoint và cách xác thực Bearer đã được kiểm tra bằng request thật với khóa giả; phản hồi 401 JSON là kỳ vọng khi chưa dùng khóa thật.

## 5. Lưu ý vận hành

- Không chạy đồng thời bản local hoặc workflow khác với cùng Telegram token; có thể gây lỗi 409 hoặc tranh tin nhắn.
- Workflow tự nối lượt sau khoảng 5 giờ 40 phút như bản GitHub trước.
- Các model có hậu tố free vẫn có thể thay đổi hạn mức hoặc ngừng phục vụ theo chính sách của SandBase/TokenRouter.
- Log công khai không ghi nội dung tin nhắn và che API key nếu xuất hiện trong lỗi.
