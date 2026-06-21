# SmartCane — Kế hoạch kiến trúc & triển khai nền tảng AgTech cho cây mía

> Tài liệu thiết kế hệ thống production-ready: Spring Boot + ReactJS + Python (AI), microservices, Outbox Pattern, Space-Based Architecture, trọng tâm Agentic AI, có tầng IoT/sensor thực tế.

---

## 0. Tóm tắt định hướng (đọc trước)

Hệ thống được chia làm **3 mặt phẳng (planes)**:

1. **Control & Business plane** (Spring Boot): quản lý người dùng, rẫy mía, hoạt động canh tác, giá thị trường, thông báo. Dữ liệu cần nhất quán → ưu tiên transaction + Outbox + Saga.
2. **Data/Telemetry plane** (Spring Boot + Space-Based): nuốt dữ liệu cảm biến và lượt đọc realtime với throughput cao, tải biến động mạnh (mùa thu hoạch, cảnh báo bão) → Space-Based Architecture để bỏ nút thắt database.
3. **Intelligence plane** (Python): Agentic AI làm "kỹ sư nông nghiệp ảo" — vừa hỏi đáp (reactive), vừa tự chủ động cảnh báo (proactive), vừa chẩn đoán bệnh qua ảnh.

Nguyên tắc xuyên suốt: **event-driven** (Kafka là xương sống), **polyglot persistence** (mỗi loại dữ liệu một loại kho phù hợp), **offline-first** cho người dùng vùng sóng yếu.

---

## 1. Bản đồ Microservices

Mỗi service sở hữu database riêng (database-per-service), giao tiếp đồng bộ qua REST/gRPC khi cần truy vấn tức thời và bất đồng bộ qua Kafka khi phát sự kiện.

| Service | Ngôn ngữ | Trách nhiệm chính | Kho dữ liệu |
|---|---|---|---|
| **API Gateway** | Spring Cloud Gateway | Routing, rate-limit, auth filter, BFF cho mobile/web | — |
| **Identity Service** | Spring Boot + Keycloak | Tài khoản nông dân, HTX (hợp tác xã), vai trò, OIDC/JWT | PostgreSQL |
| **Farm Service** (Crop) | Spring Boot | Hồ sơ rẫy mía: ranh giới GPS, giống mía, ngày xuống giống, giai đoạn sinh trưởng | PostgreSQL + PostGIS |
| **Cultivation Service** | Spring Boot | Nhật ký canh tác (tưới, bón phân, sâu bệnh), lịch chăm sóc chuẩn | PostgreSQL |
| **Weather Service** | Spring Boot | Lấy & cache dự báo theo GPS từ API ngoài, phát event thời tiết cực đoan | PostgreSQL + Redis |
| **Market Service** | Spring Boot | Crawl giá mía/đường, lịch sử giá, định giá theo độ Brix | PostgreSQL |
| **Telemetry Service** | Spring Boot (Space-Based) | Nuốt dữ liệu cảm biến qua MQTT, phát hiện bất thường, phục vụ dashboard realtime | TimescaleDB + Hazelcast |
| **Device Service** | Spring Boot | Đăng ký/quản lý thiết bị IoT, provisioning, OTA, trạng thái online/offline | PostgreSQL |
| **AI Agent Service** | Python (FastAPI) | RAG, agent loop, chẩn đoán ảnh, sinh khuyến nghị | PostgreSQL + pgvector / Qdrant |
| **Notification Service** | Spring Boot | Gửi SMS / Zalo ZNS / Push / Email, dedup, retry | PostgreSQL + Redis |
| **Config & Discovery** | Spring Cloud Config + Eureka/Consul | Cấu hình tập trung, service registry | — |

> **Lưu ý ranh giới:** AI Service KHÔNG tự đọc DB của service khác. Nó gọi API hoặc tiêu thụ event. Giữ ranh giới sạch để sau này tách/scale độc lập.

---

## 2. Kiến trúc dữ liệu (Polyglot Persistence)

| Loại dữ liệu | Đặc tính | Kho phù hợp |
|---|---|---|
| Nghiệp vụ giao dịch (user, rẫy, nhật ký) | ACID, quan hệ | **PostgreSQL** |
| Dữ liệu không gian (ranh giới rẫy) | Geo query | **PostGIS** |
| Telemetry cảm biến | Ghi nhiều, time-series, downsample | **TimescaleDB** (hoặc InfluxDB) |
| Hot data realtime | Đọc/ghi cực nhanh trong RAM | **Hazelcast / Apache Ignite** |
| Vector tri thức nông nghiệp | Similarity search | **pgvector** (nhỏ) hoặc **Qdrant** (lớn) |
| Cache, session, rate-limit | TTL ngắn | **Redis** |
| Ảnh lá bệnh, tài liệu | Object lớn | **MinIO / S3** |
| Sự kiện liên service | Stream, replay | **Kafka** |

---

## 3. Các Pattern chịu tải

### 3.1. Outbox Pattern — đảm bảo không mất sự kiện

**Vấn đề giải quyết:** "dual write" — khi vừa ghi DB vừa publish Kafka, nếu publish lỗi sau khi commit DB thì sự kiện mất (hoặc ngược lại). Ví dụ: nông dân ghi "đã bón phân" → cần đồng thời cập nhật DB *và* báo cho AI Agent + Notification. Mất event = AI tư vấn sai lịch.

**Cách làm trong Spring Boot:**

```
[Cultivation Service]
  BEGIN TX
    INSERT INTO activities (...)            -- dữ liệu nghiệp vụ
    INSERT INTO outbox (id, aggregate, payload, status='NEW')  -- cùng 1 transaction
  COMMIT
        │
        ▼ (CDC đọc WAL của bảng outbox)
   [Debezium Connector] ──► [Kafka topic: cultivation.events]
        │
        ▼
   [AI Service] [Notification Service] [Telemetry Service]...
```

- Ghi bảng nghiệp vụ và bảng `outbox` trong **cùng một local transaction** → nguyên tử, không bao giờ lệch.
- **Debezium** (Change Data Capture) tail WAL của Postgres, đẩy bản ghi outbox sang Kafka. (Phương án nhẹ hơn: một `@Scheduled` polling publisher đọc các dòng `status='NEW'`, publish rồi đánh dấu `SENT`.)
- Consumer xử lý **idempotent**: dedup theo `event_id` (lưu bảng `processed_events` hoặc key Redis) để chịu được "at-least-once delivery".

**Áp dụng ở:** mọi sự kiện thay đổi trạng thái cần lan tỏa — ghi nhật ký canh tác, cảnh báo thời tiết, thay đổi giá, lệnh gửi thông báo.

### 3.2. Space-Based Architecture (SBA) — bỏ nút thắt database

**Vấn đề giải quyết:** tải biến động cực mạnh và khó dự đoán. Ngày thường vài nghìn lượt đọc; khi có **cảnh báo bão** hoặc **mùa thu hoạch** (mọi người cùng tra giá, cùng đẩy dữ liệu cảm biến) → spike gấp hàng chục lần. Một database trung tâm sẽ là điểm nghẽn.

**Thành phần SBA và ánh xạ vào hệ thống:**

```
         ┌──────────────── Virtualized Middleware ────────────────┐
         │  Messaging Grid  │  Data Grid  │  Processing Grid  │ Deployment Mgr │
         └────────┬──────────────┬───────────────┬────────────────┬──────────┘
                  │              │               │                │ (auto scale theo tải)
        ┌─────────▼───┐  ┌───────▼─────┐  ┌──────▼──────┐
        │ Processing  │  │ Processing  │  │ Processing  │   ← mỗi PU chứa logic
        │ Unit (PU) 1 │  │ Unit (PU) 2 │  │ Unit (PU) 3 │     + bản sao in-memory grid
        │ + Hazelcast │  │ + Hazelcast │  │ + Hazelcast │
        └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
               └─────────────── Data Pump (async) ──────────┐
                                                            ▼
                                              [TimescaleDB / PostgreSQL]
                                              (Data Writer ghi nền, Data Reader nạp lại)
```

- **Processing Unit (PU):** Telemetry PU, Price PU, Dashboard PU — mỗi PU giữ "hot data" trong **Hazelcast** (in-memory data grid được replicate giữa các PU). Đọc/ghi thẳng vào RAM, **không chạm DB** ở đường nóng.
- **Data Pump:** đẩy thay đổi xuống TimescaleDB/Postgres **bất đồng bộ** (chấp nhận eventual persistence).
- **Deployment Manager:** tự bung thêm PU khi tải tăng, thu lại khi giảm (elastic) → đây là điểm cốt lõi giúp chịu spike.

**Áp dụng ở:** đường nuốt telemetry tốc độ cao, dashboard realtime, tra cứu giá lúc cao điểm.

> **Cảnh báo dùng đúng chỗ:** SBA hợp với dữ liệu volume cao, tải biến động, chấp nhận nhất quán cuối (eventual consistency). **Không** dùng cho dữ liệu cần ACID nghiêm ngặt (thanh toán, đăng ký tài khoản) — phần đó giữ ở Control plane với transaction + Outbox.

### 3.3. Pattern bổ sung (cần để "đúng chuẩn dự án")

- **Saga Pattern:** giao dịch phân tán không có 2PC. VD luồng "đăng ký HTX → tạo rẫy mẫu → cấp thiết bị IoT → gửi chào mừng" trải nhiều service; dùng saga (choreography qua Kafka hoặc orchestration) + bước **compensation** khi lỗi.
- **CQRS:** tách model ghi và model đọc cho dashboard read-heavy (đọc từ materialized view / Hazelcast, ghi vào DB chuẩn hóa).
- **Circuit Breaker / Bulkhead / Retry** (Resilience4j): chống lỗi lan truyền khi API thời tiết ngoài chết hoặc AI service chậm.
- **Strangler Fig:** chừa sẵn cổng IoT để dần thay data dự báo bằng data cảm biến thật khi HTX mua phần cứng — không phải viết lại hệ thống.
- **API Gateway + BFF:** một BFF cho mobile (payload gọn, offline-friendly), một cho web admin.

---

## 4. Tầng IoT & cảm biến thực tế (phần bổ sung cho đúng chuẩn IoT)

Đây là phần thường bị làm hời hợt. Để "thật" thì cần đủ chuỗi: **Sensor → Edge → Mạng → Broker → Ingest → Lưu trữ → AI**.

### 4.1. Cảm biến phù hợp cây mía

| Cảm biến | Đo gì | Vì sao quan trọng với mía |
|---|---|---|
| Độ ẩm đất (capacitive) | % nước trong đất | Quyết định lịch tưới, tránh úng/hạn |
| Nhiệt độ đất | °C vùng rễ | Ảnh hưởng nảy mầm, hút dinh dưỡng |
| EC đất | Độ dẫn điện (mặn/dinh dưỡng) | Cảnh báo dư/thiếu phân, đất nhiễm mặn |
| pH đất | Độ chua | Mía thích pH 5.5–7.5; lệch → khóa dinh dưỡng |
| Nhiệt độ & ẩm không khí (SHT31) | Vi khí hậu tán lá | Dự báo nấm bệnh, stress nhiệt |
| Lượng mưa (tipping bucket) | mm mưa | Hiệu chỉnh lịch bón phân, tưới |
| **Khúc xạ kế Brix** | % đường | **Quyết định thời điểm thu hoạch tối ưu** — giá mía gắn chữ đường (CCS) |
| NPK đất (tùy chọn) | Đạm–lân–kali | Khuyến nghị bón chính xác (precision fertilizing) |

### 4.2. Phần cứng Edge

- **MCU node:** ESP32 (rẻ, có WiFi/BLE) hoặc cho vùng xa dùng module **LoRa**; trạm tổng hợp dùng **Raspberry Pi**.
- **Nguồn:** pin + **tấm pin mặt trời** (rẫy không có điện lưới).
- **Xử lý biên (edge):** gom mẫu, lọc nhiễu, phát hiện bất thường sơ bộ ngay tại gateway để **giảm băng thông** trước khi gửi lên cloud — bắt buộc với vùng sóng yếu.

### 4.3. Mạng & giao thức (chọn theo vùng phủ sóng)

- **LoRaWAN** (qua **ChirpStack** hoặc The Things Network): tầm xa vài km, tiêu thụ thấp — **lựa chọn chính cho nông thôn**.
- **NB-IoT / 4G:** nơi có sóng di động.
- Truyền tải lên cloud: **MQTT over TLS** (QoS 1) tới broker **EMQX/HiveMQ/Mosquitto**.
- Chuẩn payload: **Sparkplug B** (chuẩn hóa topic & dữ liệu công nghiệp), kèm **Last-Will-Testament** để phát hiện thiết bị rớt mạng.
- Thiết bị tài nguyên hạn chế có thể dùng **CoAP**.

### 4.4. Luồng dữ liệu IoT

```
[Sensor node + solar] ──LoRa──► [LoRaWAN Gateway/ChirpStack] ──MQTT/TLS──► [EMQX Broker]
        │ (Sparkplug B, QoS1, LWT)                                              │
        ▼                                                                       ▼
  [Edge: gom mẫu, lọc, phát hiện bất thường]                          [Telemetry Service]
                                                                              │
                                          ┌───────────────────────────────────┤
                                          ▼                                   ▼
                                   [TimescaleDB]                      [Kafka: telemetry.raw]
                                  (lưu time-series,                         │
                                   downsample, retention)                   ▼
                                                                    [AI Agent Service tiêu thụ]
```

### 4.5. Quản lý thiết bị (Device Service)

Provisioning (cấp danh tính + chứng chỉ TLS cho mỗi thiết bị), **OTA firmware update**, device registry, theo dõi online/offline qua LWT, hiệu chỉnh (calibration) cảm biến định kỳ.

---

## 5. Agentic AI Service — "Kỹ sư nông nghiệp ảo" (trọng tâm)

Đây là điểm nhấn của dự án. Mục tiêu: không chỉ trả lời, mà **chủ động hành động** giúp bà con.

### 5.1. Kiến trúc tổng thể (Python / FastAPI)

```
                         ┌──────────────────────────────┐
   Câu hỏi nông dân ────►│        AGENT ORCHESTRATOR     │
   Sự kiện (Kafka)  ────►│    (LangGraph / state machine)│
                         │  Perceive → Reason → Act → Observe (loop)
                         └───────┬──────────────┬─────────┘
                                 │              │
                  ┌──────────────▼───┐   ┌──────▼─────────────┐
                  │   RAG Retriever   │   │   TOOLS (function   │
                  │  (pgvector/Qdrant)│   │   calling)          │
                  │  cẩm nang, quy     │   │  - get_weather()    │
                  │  trình kỹ thuật    │   │  - get_plot_history()│
                  └───────────────────┘   │  - get_growth_stage()│
                                          │  - get_sensor_data() │
                  ┌───────────────────┐   │  - get_market_price()│
                  │  Vision Model      │   │  - search_knowledge()│
                  │  (phân loại bệnh   │   │  - send_recommend()  │
                  │   từ ảnh lá)       │   └──────────────────────┘
                  └───────────────────┘
                                 │
                                 ▼
                          [Memory: ngắn hạn (hội thoại) + dài hạn (per-rẫy, sở thích)]
```

### 5.2. RAG — trả lời chính xác, có dẫn nguồn

1. Thu thập tài liệu: cẩm nang trồng mía của Bộ NN, quy trình kỹ thuật của viện/nhà máy đường, sổ tay sâu bệnh.
2. Chunk → embedding → lưu vector (pgvector/Qdrant) kèm **metadata** (nguồn, giống mía, vùng).
3. Khi hỏi "lá mía đốm vàng xịt thuốc gì" → retrieve đúng đoạn → LLM tổng hợp câu trả lời **kèm trích dẫn nguồn**.
4. **Guardrail:** nếu độ tin cậy thấp hoặc bệnh nghiêm trọng → AI nói rõ "không chắc" và **đề xuất liên hệ cán bộ khuyến nông**. Đây là yêu cầu an toàn bắt buộc — tư vấn sai thuốc gây hại thật.

### 5.3. Ba dạng Agent

1. **Reactive Agent (hỏi–đáp):** chatbot trong app, dùng RAG + tool để tư vấn theo ngữ cảnh rẫy cụ thể.
2. **Proactive / Autonomous Agent (điểm nhấn):** chạy theo lịch + trigger sự kiện. Đọc dự báo thời tiết ngày mai + lịch sử bón phân → tự gửi: *"Ngày mai mưa lớn, chú Ba khoan bón phân đợt 2 kẻo trôi phân."* Vòng lặp: lắng nghe event thời tiết (Kafka) → suy luận → gọi `send_recommendation()`.
3. **Diagnostic Agent (thị giác):** nông dân chụp ảnh lá bệnh → model phân loại bệnh (CNN fine-tune hoặc multimodal LLM) → ghép RAG ra phác đồ xử lý → ghi vào nhật ký rẫy.

### 5.4. Bộ nhớ & an toàn

- **Short-term:** ngữ cảnh hội thoại hiện tại.
- **Long-term:** hồ sơ từng rẫy, lịch sử khuyến nghị, sở thích nông dân → cá nhân hóa.
- **Guardrails:** giới hạn phạm vi (chỉ nông nghiệp), bắt buộc dẫn nguồn, ngưỡng tin cậy, **human-in-the-loop** cho quyết định rủi ro cao (phun thuốc liều mạnh, chẩn đoán dịch bệnh diện rộng).
- **Đánh giá:** log mọi quyết định agent để review; tập eval câu hỏi nông nghiệp để đo độ chính xác trước khi lên production.

---

## 6. Tích hợp dữ liệu ngoài

- **Weather:** Weather Service gọi API dự báo theo GPS từng rẫy, cache Redis, phát event `weather.extreme` khi vượt ngưỡng (mưa lớn, nắng nóng, rét).
- **Market:** worker crawl giá mía/đường theo lịch (Spring `@Scheduled` hoặc job riêng), chuẩn hóa, lưu lịch sử, phát event `price.updated`. Lưu ý tôn trọng `robots.txt`/điều khoản nguồn dữ liệu, ưu tiên API chính thức nếu có.

---

## 7. Hạ tầng, DevOps, Observability, Security

| Hạng mục | Lựa chọn |
|---|---|
| Đóng gói | **Docker**; mỗi service một image |
| Điều phối | **Docker Compose** (giai đoạn đầu) → **Kubernetes** (khi scale) |
| CI/CD | **GitHub Actions** → build, test, scan, deploy |
| Event backbone | **Kafka** (+ Schema Registry để versioning event) |
| CDC | **Debezium** (cho Outbox) |
| Observability | **Prometheus + Grafana** (metrics), **OpenTelemetry + Jaeger** (tracing), **Loki/ELK** (logs) |
| Security | **Keycloak** (OAuth2/OIDC), TLS mọi nơi, **Vault** (secrets), chứng chỉ riêng cho thiết bị IoT |
| Cloud | AWS EC2/EKS hoặc tương đương; MinIO/S3 cho object |

**Resilience bắt buộc:** circuit breaker (Resilience4j), retry + backoff, idempotency consumer, dead-letter queue cho event lỗi.

---

## 8. Những thiếu sót quan trọng được bổ sung

Đây là các điểm "đời thực" mà bản kế hoạch gốc chưa nêu nhưng **bắt buộc** với người dùng là nông dân:

1. **Offline-first mobile:** app phải dùng được khi mất sóng — lưu cục bộ (SQLite), hàng đợi đồng bộ khi có mạng lại. Vùng rẫy thường sóng yếu.
2. **Kênh phụ cho điện thoại "cục gạch":** không phải ai cũng có smartphone → **SMS / Zalo ZNS / USSD** cho cảnh báo quan trọng.
3. **UX cho người ít rành công nghệ:** nút lớn, ít chữ, **nhập liệu bằng giọng nói**, icon trực quan, tiếng Việt + có thể đọc to (TTS).
4. **Multi-tenancy:** HTX quản lý nhiều nông dân/rẫy; cần phân quyền theo tổ chức.
5. **Data governance & quyền riêng tư:** vị trí GPS rẫy, sản lượng là dữ liệu nhạy cảm — cần chính sách rõ ràng, đồng thuận người dùng, không lộ ra ngoài.
6. **Hiệu chỉnh & độ tin cậy cảm biến:** quy trình calibration, xử lý cảm biến lỗi/trôi giá trị, gắn cờ dữ liệu nghi ngờ trước khi đưa vào AI.
7. **Seed data & lịch chăm sóc chuẩn:** ngay cả khi chưa có cảm biến, hệ thống vẫn hữu ích nhờ lịch canh tác chuẩn theo giống mía + dữ liệu thời tiết.

---

## 9. Lộ trình triển khai (có mốc kỹ thuật)

### Giai đoạn 1 — Nền tảng & MVP (chạy được không cần phần cứng)
- Identity, Farm, Cultivation, Weather, Market, Notification, API Gateway.
- Hồ sơ rẫy mía + lịch chăm sóc chuẩn + giá thị trường.
- Dựng **Kafka + Outbox + Debezium** ngay từ đầu (đừng để sau mới gắn — rất khó retrofit).
- Mobile app offline-first cơ bản; web admin cho HTX.

### Giai đoạn 2 — Trí tuệ (trọng tâm Agentic AI)
- AI Service: RAG hỏi–đáp bệnh cây + Proactive Agent cảnh báo thời tiết/bón phân.
- Diagnostic Agent qua ảnh.
- Bộ guardrails + tập eval + human-in-the-loop.

### Giai đoạn 3 — IoT thật & quy mô
- Telemetry + Device Service, MQTT/EMQX, LoRaWAN/ChirpStack, TimescaleDB.
- Áp **Space-Based Architecture** cho đường telemetry + dashboard realtime.
- Tích hợp Brix/độ ẩm cho HTX lớn; chuyển dần data dự báo → data cảm biến (Strangler Fig).
- Chuyển sang Kubernetes, hoàn thiện observability & auto-scaling.

---

## 10. Tech stack tổng hợp

- **Frontend:** ReactJS (web admin/HTX) + React Native hoặc Flutter (mobile nông dân, offline-first).
- **Backend nghiệp vụ:** Spring Boot (Spring Cloud Gateway, Config, Resilience4j), PostgreSQL/PostGIS.
- **AI:** Python + FastAPI, LangGraph (agent), pgvector/Qdrant, model thị giác cho chẩn đoán bệnh.
- **Realtime/Load:** Hazelcast (Space-Based), TimescaleDB, Redis.
- **Event & tích hợp:** Kafka + Schema Registry, Debezium (Outbox CDC).
- **IoT:** EMQX (MQTT), ChirpStack (LoRaWAN), Sparkplug B, ESP32/RaspberryPi + solar.
- **Hạ tầng:** Docker → Kubernetes, GitHub Actions, Keycloak, Vault, Prometheus/Grafana, OpenTelemetry/Jaeger, MinIO/S3.

---

## 11. Rủi ro & lưu ý chốt

- **Đừng over-engineer ở Giai đoạn 1:** Space-Based + K8s chỉ thực sự cần khi có tải/telemetry thật. Nhưng **phải** dựng Outbox + Kafka sớm vì khó thêm sau.
- **An toàn tư vấn nông nghiệp:** AI luôn dẫn nguồn, biết nói "không chắc", có đường escalate tới cán bộ khuyến nông.
- **Kết nối vùng sâu:** thiết kế xoay quanh giả định "mạng chập chờn", không phải "mạng luôn có".
- **Chi phí:** LoRaWAN + solar + edge giúp giảm rào cản phần cứng; cho phép HTX dùng chung gateway.
