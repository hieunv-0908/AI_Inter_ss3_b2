# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Phân tích nguyên nhân lỗi

Đoạn mã ban đầu:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

### Nguyên nhân 1: Chưa khai báo media type SSE

Nếu endpoint được thiết kế để trả Server-Sent Events, nên khai báo rõ:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Ví dụ:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
```

Điều này giúp Spring WebFlux biết response phải được truyền dưới dạng:

```text
text/event-stream
```

thay vì xử lý response như một kiểu REST thông thường.

### Nguyên nhân 2: `Flux` chưa chắc đồng nghĩa với streaming thực sự

Đây là điểm quan trọng nhất.

Việc Controller trả:

```java
Flux<String>
```

không tự động đảm bảo LLM đang stream token/chunk theo thời gian thực.

Phương thức:

```java
chatModel.stream(...)
```

phải thực sự phát ra các phần tử (`onNext`) trong khi LLM đang sinh câu trả lời.

Nếu implementation bên dưới thực chất chờ LLM hoàn thành toàn bộ câu trả lời rồi mới phát một `response`, thì Controller dù sử dụng `Flux` vẫn chỉ nhận được dữ liệu sau khoảng 15–20 giây.

Nói cách khác:

```text
LLM tạo token
     ↓
chatModel.stream()
     ↓
Flux phát chunk
     ↓
WebFlux
     ↓
SSE
     ↓
Client
```

chỉ hoạt động streaming khi từng chunk thực sự được phát từ upstream.

Nếu upstream hoạt động như:

```text
LLM tạo toàn bộ câu trả lời
     ↓
đợi 20 giây
     ↓
trả một response duy nhất
     ↓
Flux
```

thì không thể có hiệu ứng stream thực sự.

---

# 2. Cơ chế SSE trong Spring WebFlux

SSE (Server-Sent Events) là cơ chế cho phép server giữ HTTP connection mở và liên tục gửi các event tới client.

Luồng xử lý có thể hình dung:

```text
Client
  │
  │ GET /api/v1/ai/stream
  ▼
Spring WebFlux
  │
  │ subscribe()
  ▼
Flux<String>
  │
  ├──── chunk 1 ────► Client
  │
  ├──── chunk 2 ────► Client
  │
  ├──── chunk 3 ────► Client
  │
  ├──── chunk 4 ────► Client
  │
  └──── complete ────► Connection kết thúc
```

`Flux` là một Reactive Streams `Publisher`. Nó có thể phát nhiều phần tử theo thời gian:

```text
onNext(chunk 1)
onNext(chunk 2)
onNext(chunk 3)
...
onComplete()
```

WebFlux có thể serialize từng phần tử và ghi xuống HTTP response mà không cần chờ toàn bộ `Flux` hoàn thành.

Với SSE, dữ liệu trên HTTP thường có dạng:

```text
data: chunk 1

data: chunk 2

data: chunk 3

```

Mỗi event được phân tách bằng một dòng trống.

Do đó client có thể nhận được:

```text
chunk 1
```

ngay khi server phát chunk 1, thay vì phải chờ:

```text
chunk 1 + chunk 2 + chunk 3 + ... + chunk cuối
```

---

# 3. Vì sao `Flux<String>` phù hợp với SSE?

Ví dụ:

```java
Flux.just(
    "Xin ",
    "chào ",
    "bạn!"
)
```

có thể phát lần lượt:

```text
onNext("Xin ")
onNext("chào ")
onNext("bạn!")
onComplete()
```

Khi được sử dụng với SSE, client có thể nhận tương ứng:

```text
data: Xin

data: chào

data: bạn!
```

Điểm khác biệt quan trọng:

### REST thông thường

```text
Server xử lý
    ↓
đợi hoàn thành
    ↓
tạo response
    ↓
Client nhận
```

### SSE + WebFlux

```text
Server bắt đầu xử lý
    ↓
chunk 1 ─────────────► Client
    ↓
chunk 2 ─────────────► Client
    ↓
chunk 3 ─────────────► Client
    ↓
...
    ↓
hoàn thành
```

---

# 4. Controller được sửa

Một Controller SSE cơ bản:

```java
package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                );
    }
}
```

Điểm thay đổi quan trọng so với code ban đầu là:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

---

# 5. Phiên bản an toàn hơn

Trong thực tế, response của LLM có thể có chunk không chứa text hoặc có giá trị `null`. Vì vậy nên lọc dữ liệu trước khi gửi cho client.

```java
package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text ->
                        text != null && !text.isEmpty()
                );
    }
}
```

Cách này tránh việc gửi những chunk rỗng/null xuống client.

---

# 6. Có thể sử dụng `ServerSentEvent<String>` để rõ ràng hơn

Nếu muốn biểu diễn SSE một cách tường minh, Controller có thể trả:

```java
package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text ->
                        text != null && !text.isEmpty()
                )
                .map(text ->
                        ServerSentEvent.<String>builder()
                                .data(text)
                                .build()
                );
    }
}
```

Khi đó mỗi chunk được đóng gói thành một SSE event rõ ràng.

---

# 7. Một điểm rất quan trọng: không được dùng blocking code

WebFlux được thiết kế theo mô hình reactive/non-blocking. Vì vậy không nên viết kiểu:

```java
String result = chatModel.call(new Prompt(message));

return Flux.just(result);
```

vì:

```java
chatModel.call(...)
```

có thể phải chờ LLM hoàn thành toàn bộ câu trả lời.

Khi đó luồng thực tế trở thành:

```text
Request
  ↓
chatModel.call()
  ↓
BLOCK ~20 giây
  ↓
Flux.just(fullResponse)
  ↓
Client nhận toàn bộ
```

Đây không phải streaming.

Thay vào đó cần sử dụng API streaming thực sự:

```java
chatModel.stream(...)
```

để dữ liệu được phát dần:

```text
Request
  ↓
chatModel.stream()
  ↓
chunk 1 ──► Client
  ↓
chunk 2 ──► Client
  ↓
chunk 3 ──► Client
  ↓
...
```

---

# 8. Kết luận

Lỗi không đơn giản chỉ là "`Flux` không hoạt động".

Có hai điều kiện cần đồng thời thỏa mãn:

1. **HTTP endpoint phải được cấu hình cho SSE**, ví dụ:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

2. **Nguồn dữ liệu phải thực sự streaming**, tức `chatModel.stream(...)` phải phát các chunk trong quá trình LLM sinh câu trả lời.

Controller hoàn chỉnh được khuyến nghị:

```java
@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
public Flux<ServerSentEvent<String>> getStreamResponse(
        @RequestParam String message) {

    return chatModel.stream(new Prompt(message))
            .map(response ->
                    response.getResult()
                            .getOutput()
                            .getText()
            )
            .filter(text ->
                    text != null && !text.isEmpty()
            )
            .map(text ->
                    ServerSentEvent.<String>builder()
                            .data(text)
                            .build()
            );
}
```

Nếu sau khi thêm `TEXT_EVENT_STREAM_VALUE` mà client vẫn phải chờ 15–20 giây, cần kiểm tra **implementation của `chatModel.stream()` và HTTP client/proxy**. Khi đó vấn đề không còn nằm ở annotation của Controller mà có thể nằm ở upstream LLM, adapter Spring AI, buffering của server/proxy hoặc cách client đọc SSE.
