# daq-mq-bridge

從 NI 擷取卡或模擬訊號讀取多通道資料，經由 RabbitMQ 存成 Parquet，並回報途中遺失的每個區塊。

[English](README.md)

```text
來源 (NI / 模擬)
   |  採集執行緒
   v
有上限的 buffer
   |  傳送執行緒：重連、publisher confirms
   v
RabbitMQ  exchange -> queue        (格式錯誤的訊息 -> dead-letter queue)
   |
   v
消費端  檢查序號 -> Parquet
```

## 快速開始

只需要 Docker。

```bash
git clone https://github.com/JW-Albert/daq-mq-bridge.git && cd daq-mq-bridge
docker compose up
```

這會模擬 4 個通道，以 12,800 Hz 執行 60 秒。用 `docker compose cp consumer:/data ./data`
取出檔案，用 `docker compose down --volumes` 清除環境。

## 實測結果

以真實 broker 執行整合測試，環境為 GitHub 代管的 `ubuntu-latest` runner、Python 3.14.11，以及 Docker 中的
RabbitMQ 4.4.2（[2026-12-30 的執行紀錄](https://github.com/JW-Albert/daq-mq-bridge/actions/runs/52773789485)）。
全部使用模擬來源，4 個通道、每通道 12,800 Hz。

| 情境 | 結果 |
|---|---|
| 執行 60 秒 | 每通道送出並存檔 768,000 個樣本，沒有缺口 |
| 執行 40 秒，途中重啟 broker | 採集到的資料全部存檔，沒有缺口 |
| broker 停機直到 buffer 滿 | 消費端看到的缺口等於丟棄的區塊數 |
| SIGTERM，時限 3 秒，broker 可連線或不可連線 | 都在時限內結束，並回報未送出的區塊 |

這些測試驗證的是正確性，不是最大吞吐量。比較 JSON 與二進位格式的效能腳本還沒有執行過，因此不列數字。自行執行的方式：

```bash
pip install --editable . --group dev   # 需要 Python 3.12 與 pip 25.1 以上
pytest                                 # 單元測試
pytest -m integration                  # 需要 Docker，約需數分鐘
python benchmarks/message_format.py    # 比較 JSON 與二進位格式的大小和吞吐量
```

## 可靠性設計

從 buffer 到 Parquet 的傳送保證設計為 **at-least-once**，消費端以 `session_id` 和 `sequence`
去除重複。

依設計不會遺失資料的情況：

- **RabbitMQ 重啟或網路中斷**，前提是 buffer 沒有滿。區塊會保留到 broker 確認收到為止，斷線後以指數退避重連。
- **queue 不存在**。訊息以 `mandatory` 發送，broker 會退回，傳送端重新宣告 queue 後重送。
- **消費端當掉**。檔案同步到磁碟後才會 ack。

會遺失資料的情況：

- **斷線太久導致 buffer 滿**。最舊的區塊會被丟棄，並計數和記錄。
- **傳送端當掉或被強制終止**。記憶體中的區塊會消失。
- **關閉時間超過 `producer.shutdown_timeout_s`**。未送出的區塊數會寫入 log，結束代碼為 1。
- **驅動程式回報讀取錯誤**，例如緩衝區溢位。程式會計數、重啟 task，並跳過一個序號。這個缺口只表示有樣本遺失，不代表遺失的數量。
- **RabbitMQ 的磁碟損毀**。queue 沒有副本。

消費端以「已收到的最大序號之前缺了哪些序號」判斷缺口，因此看不到 session 最後面遺失的區塊，這部分要看傳送端的 log。

## 使用 NI 硬體

**目前狀態：尚未以實機驗證。** NI 來源只有以 mock 撰寫的測試。

1. 安裝 [NI-DAQmx 驅動程式](https://www.ni.com/en/support/downloads/drivers/download.ni-daq-mx.html)。
2. 在本 repo 執行 `pip install '.[ni]'`。
3. 複製 `config/ni.example.toml` 並修改通道設定。支援電壓、電流和加速規通道。
4. 設定帳密，並在兩個終端機分別啟動兩個程式：

```bash
export RABBITMQ_USERNAME=... RABBITMQ_PASSWORD=...
daq-mq-bridge consume --config my-config.toml
daq-mq-bridge produce --config my-config.toml
```

帳密只從環境變數讀取，寫在 TOML 裡會被視為錯誤。

## 限制與後續規劃

- 一次只有一個區塊等待確認，吞吐量上限是每次 broker 往返一個區塊。網路延遲高時請加大區塊。
- 與 RabbitMQ 的連線沒有加密，請在可信任的網路使用。
- 每個 queue 只執行一個消費端。多個消費端看不到彼此的重複與缺口。
- queue 沒有大小上限。消費端長時間離線時，queue 會持續成長，直到 broker 阻擋發送。
- 時間戳依取樣時脈推算，長時間執行可能與系統時間有偏差，詳見
  [docs/message-format.md](docs/message-format.md)。
- v0.2 規劃：加入泓格 PET-AR400 來源。

## 專案來源

本專案由同一作者先前的兩個資料擷取專案精簡整合而成。程式碼是重新撰寫的，不是 fork。

| 原專案 | 用途 | 保留的部分 | 改變的部分 |
|---|---|---|---|
| `NiDAQ-Python-Package-Unit` | 以 Python 讀取 NI-DAQmx 通道，用 INI 檔設定 | 電壓、電流、加速規通道與連續取樣 | 改用 TOML 並驗證設定、可正常停止、讀取錯誤會計數 |
| [`ICP-DAS_PET-AR400`](https://github.com/JW-Albert/ICP-DAS_PET-AR400) | 以 C++ 讀取泓格 PET-AR400，將 JSON 送到 RabbitMQ | 以 RabbitMQ 分隔採集與消費端、以 Docker Compose 部署 | 改用帶序號與時間戳的二進位區塊、publisher confirms、執行中斷線重連、有上限的 buffer |

模擬來源、Parquet 消費端，以及重複與缺口檢查是新增的功能。PET-AR400 來源本身尚未納入。

## 授權

[MIT](LICENSE)
