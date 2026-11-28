# 设备接入口定位服务

设备移位后，网管按 **VLAN + MAC** 定位它接在哪台交换机的哪个端口。
FastAPI + SQLite，轮询器按轮次上报各交换机的完整 MAC 表，服务据此给出
唯一接入口、全部冲突口或未定位。

## 启动

```bash
docker compose up -d --build      # 服务监听 8000 端口，数据持久化在 locator-data 卷
```

本地开发：

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
pytest tests/ -q
```

配置（环境变量）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `TABLE_TTL_SECONDS` | `900` | 表有效期：采集时刻距今超过该值的表不参与定位 |
| `DB_PATH` | `locator.db`（镜像内 `/data/locator.db`） | SQLite 文件路径 |

## 接口

### 轮询器：整表上报

```
PUT /switches/{switch_id}/mac-table
{
  "round": 12,                          # 轮次号，只有更高轮次才换表，否则忽略
  "collected_at": "2026-11-27T08:00:00Z",   # 采集时刻，也接受 epoch 秒
  "entries": [{"vlan": 100, "mac": "aa:bb:cc:dd:ee:ff", "port": "Gi1/0/5"}, ...]
}
```

- 上报的是该交换机的**完整** MAC 表，换表在同一事务内整体完成；
  换表期间查询照常，换表失败（如报文校验不过）则旧表原样保留。
- 响应 `replaced: false, reason: "stale_round"` 表示轮次不够新，旧表未动。

### 网管：互联口清单整批替换

```
PUT /interconnect-ports
{"ports": [{"switch_id": "sw1", "port": "Gi1/0/48"}, ...]}
GET  /interconnect-ports        # 查看当前清单、版本、生效时刻、被移出的口
```

- 每次 PUT 用请求体**整体替换**旧清单（原子生效，失败保留旧清单），
  响应返回递增的 `version` 和 `effective_at`（生效时刻）。
- 互联口不算接入口，定位时直接排除。
- **被移出清单的口**：只有清单生效后采集的表里的记录才能让它入选，
  生效前采集的旧记录不算（防止旧的互联学习记录被误判为接入记录）；
  其余口不受影响，仍用有效期内的记录。

### 网管：定位查询

```
GET /locate?vlan=100&mac=aa-bb-cc-dd-ee-ff
```

- 只读目标 VLAN + MAC 的学习记录（MAC 支持 `:` `-` `.` 或无分隔符，大小写不限）。
- 每次定位取**同一时点**已生效的表与互联关系做判断。
- 三种结果：
  - `"status": "located"` —— 唯一接入口，见 `access_port`；
  - `"status": "conflict"` —— 多个候选，`candidates` 列出全部冲突口；
  - `"status": "not_found"` —— 未定位。

### 运维辅助

```
GET /health
GET /switches        # 各交换机当前表的轮次、采集时刻、年龄、是否在有效期内
```

## 判定规则小结

一条 `(switch, port, vlan, mac)` 记录参与定位，需同时满足：

1. 所属表是当前轮次最高的表，且采集时刻在 `TABLE_TTL_SECONDS` 有效期内；
2. `(switch, port)` 不在当前互联口清单内；
3. 若 `(switch, port)` 曾被移出清单，记录须采集于该次移出清单的生效时刻之后。

候选口恰好一个 → 唯一接入口；多于一个 → 全部作为冲突口返回；零个 → 未定位。
