# daq-mq-bridge

從 NI 擷取卡或模擬訊號讀取多通道資料，經由 RabbitMQ 存成 Parquet，並回報途中遺失的每個區塊。

[English](README.md)

## 為什麼做

擷取卡會持續取樣，不會等待磁碟或網路。如果由同一支程式負責讀取、傳送和存檔，其中一步變慢就會讓驅動程式的緩衝區溢位，
樣本因此遺失，而且往往沒有留下紀錄。本專案用 RabbitMQ 把採集與存檔分開，兩端可以各自重啟。每個區塊都有序號，
資料遺失時會看到缺口，而不是得到一個比較短、卻看不出問題的檔案。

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

## 快速開始

只需要 Docker。

```bash
git clone https://github.com/JW-Albert/daq-mq-bridge.git && cd daq-mq-bridge
docker compose up
```

這會模擬 4 個通道、12,800 Hz。傳送端在 60 秒後自行結束，消費端會繼續等待，直到按下 Ctrl+C。接著取出檔案並清除環境：

```bash
docker compose cp consumer:/data ./data    # <session_id>/<first>-<last>.parquet
docker compose down --volumes
```

## 系統架構

```mermaid
flowchart LR
    S["來源<br/>NI 或模擬"] -->|採集執行緒| B["有上限的 buffer"]
    B -->|傳送執行緒，<br/>publisher confirms| R["RabbitMQ<br/>exchange → queue"]
    R --> C["消費端<br/>檢查序號"]
    C --> P["Parquet 檔案"]
    C -.->|格式錯誤的訊息| D["dead-letter queue"]
```

傳送端的採集與發送在不同執行緒執行，消費端是獨立的程序，負責把區塊合併成檔案。細節見
[docs/architecture.md](docs/architecture.md)，訊息格式見
[docs/message-format.md](docs/message-format.md)（皆為英文）。

| 路徑 | 內容 |
|---|---|
| `src/daq_mq_bridge/` | 傳送端、消費端、資料來源與設定 |
| `config/` | 模擬來源與 NI 硬體的設定範例 |
| `tests/` | 單元測試，以及使用真實 broker 的整合測試 |
| `benchmarks/` | 比較 JSON 與二進位格式 |

## 設計決策

- **buffer 有上限，滿了丟最舊的區塊。** 沒有上限的 buffer 會在長時間斷線時耗盡記憶體。代價是滿了之後會遺失資料，
  但會計數，也會在序號上留下缺口。
- **一次只有一個未確認的區塊。** 這樣能維持順序，重送也比較單純。代價是吞吐量上限為每次 broker 往返一個區塊。
- **檔案同步到磁碟後才 ack。** 消費端當掉時，已送達的資料不會遺失。代價是訊息可能重送，消費端必須去除重複。
- **時間戳由樣本數推算，不在每次讀取時看時鐘。** 這樣能排除排程造成的抖動。代價是會慢慢偏離系統時間。

## 可靠性設計

從 buffer 到 Parquet 的傳送保證設計為 **at-least-once**，由消費端去除重複。broker 重啟、短於 buffer 容量的網路中斷，
以及消費端當掉，都不會遺失資料。buffer 滿、傳送端被強制終止、關閉超過時限、驅動程式回報讀取錯誤，或 RabbitMQ
的磁碟損毀時，會遺失資料。各種情況的說明見 [docs/architecture.md](docs/architecture.md#reliability)。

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
所有欄位說明見 [docs/configuration.md](docs/configuration.md)（英文）。

## 限制與後續規劃

- 一次只有一個區塊等待確認，吞吐量上限是每次 broker 往返一個區塊。網路延遲高時請加大區塊。
- 與 RabbitMQ 的連線沒有加密，請在可信任的網路使用。
- 每個 queue 只執行一個消費端。多個消費端看不到彼此的重複與缺口。
- queue 沒有大小上限。消費端長時間離線時，queue 會持續成長，直到 broker 阻擋發送。
- 時間戳依取樣時脈推算，長時間執行可能與系統時間有偏差，詳見
  [docs/message-format.md](docs/message-format.md)。
- 連續 5 次讀取錯誤後，傳送端會停止，不會無限重試。
- v0.2 規劃：加入泓格 PET-AR400 來源。

## 專案來源

本專案由同一作者先前的兩個資料擷取專案精簡整合而成。程式碼是重新撰寫的，不是 fork。

| 原專案 | 用途 | 保留的部分 | 改變的部分 |
|---|---|---|---|
| [`NiDAQ-Python-Package-Unit`](https://github.com/JW-Albert/NiDAQ-Python-Package-Unit) | 以 Python 讀取 NI-DAQmx 通道，用 INI 檔設定 | 電壓、電流、加速規通道與連續取樣 | 改用 TOML 並驗證設定、可正常停止、讀取錯誤會計數 |
| [`ICP-DAS_PET-AR400`](https://github.com/JW-Albert/ICP-DAS_PET-AR400) | 以 C++ 讀取泓格 PET-AR400，將 JSON 送到 RabbitMQ | 以 RabbitMQ 分隔採集與消費端、以 Docker Compose 部署 | 改用帶序號與時間戳的二進位區塊、publisher confirms、執行中斷線重連、有上限的 buffer |

模擬來源、Parquet 消費端，以及重複與缺口檢查是新增的功能。PET-AR400 來源本身尚未納入。

## 文件

以下文件為英文。

- [架構與可靠性](docs/architecture.md)
- [設定參考](docs/configuration.md)
- [訊息格式與 Parquet 結構](docs/message-format.md)

## 授權

[MIT](LICENSE)
