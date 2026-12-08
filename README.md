# OpenCode Go (WebSocket) — magpie 供应商插件

让 magpie 里多出一个 **OPG WS**（OpenCode Go over WebSocket）供应商：它用 OpenCode 官方客户端同样的
Responses-over-WebSocket 通道跟 opencode.ai 说话，而不是普通 HTTPS 请求。

内置的 `opencode-go` 供应商**不能**用这条通道：magpie 给 opencode.ai 的请求体会被强制 gzip，
而它自己判断"这轮能不能走 WebSocket"的代码只接受未压缩或 zstd 的请求体，于是每次都静默退回 HTTP
（把 `socket` 设成 `on` 也一样）。这个插件不碰那段代码：它自己发请求，所以能真正走 WS。

## 装 / 卸

从 GitHub 装：

```
magpie plugin add github:dongkid/magpie-plugin-opencode-go-ws
magpie plugin rm  magpie-plugin-opencode-go-ws
```

从本地文件夹装（开发时）：

```
magpie plugin add <克隆下来的文件夹>
magpie plugin rm  <克隆下来的文件夹>
```

包同时支持 OpenCode 1.x / magpie（`opencode.mjs`）和 OpenCode 2.x（`opencode2.mjs`，与社区仓库
其余包使用同一个适配文件）。

装好后：**插件页 → OpenCode Go (WebSocket) → 登录/添加密钥**，粘贴 `oc_sk_…`；
然后到**供应商页 → OPG WS**，勾选要用的模型（agent 的选择器里每个模型后面显示 `· OPG WS`）。
DSH 里选 `opencode-go-ws/<模型>` 即可。

不会动你现有的 `opencode-go` 供应商。

## 和内置 `opencode-go` 的区别

同一个账号、同一把 key、同一批模型（共用同一份额度池），区别只在**传输**：

| | 内置 `opencode-go` | 本插件 `opencode-go-ws` |
|---|---|---|
| 端点 | 普通 HTTPS `POST /responses` | **WebSocket** `/responses`（`OpenAI-Beta: responses_websockets=2026-02-06`）|
| 每轮上行 | 整段对话 | 一条会话一条连接，`previous_response_id` **只发新增** |
| 取消 / 并发 / 断线 | — | 都有处理：取消会通知服务端，同会话并发各走各的连接，断线整段重发且缓存照样命中 |
| 为什么内置做不到 | gzip 请求体被它的 socket 判断当成"非流式"，静默退回 HTTP | 本插件自己发请求，绕开那段判断 |

内置实现修好后（见 [yetone/magpie#9501](https://github.com/yetone/magpie/issues/9501)），两者会重叠；
届时用哪个都行，额度是同一个。

## 模型列表：读出来，不试出来

插件不会为了"看看某个模型行不行"去给它发一句话（有些模型很贵）。它只做两件免费的事：

1. `GET https://opencode.ai/inference/go/openai/v1/models`（用你的密钥，只读列表）；
2. `GET https://models.opencode.ai/api.json`（models.dev 的公开目录，取每个模型的上下文长度、
   输入模态、推理档位、价格、以及它该走哪个 API）。

两份都读不到时，退回内置的两个已知模型，并告诉 magpie"这次是旧的列表"，不会清空你已选的模型。

列表每 30 分钟最多刷新一次；模型在 magpie 编辑器里勾选后才对 agent 可见
（这一次实测：渠道返回 37 个可用模型，含 DeepSeek、GLM、Kimi、Claude、GPT、Grok、Gemini 等）。

几点说明：

- models.dev 标记为"已下线"的模型不列出（发给它只会得到 410）。
- Go 的列表里也包含 Zen 的免费模型（`…-free`）。它们其实由 Zen 服务；Go 网关可能拒绝
  （`Model … isn't included in OpenCode Go`）。magpie 内置的 `opencode-go` 会自动把这类请求
  转到 Zen 免费层，本插件目前没有做这个转接。
- 模型走哪个 API 由目录决定：OpenAI 网关的模型走本插件的 WebSocket；Anthropic / Gemini 端点的
  模型由插件以普通 HTTP 原样转发（它们不是 Responses 协议，没有 WS 一说）。

## 三个开关

| 开关 | 默认 | 作用 |
|---|---|---|
| `websocket` | 开 | 关掉 = 只走普通 HTTP（等于官方的 `socket=off`）|
| `delta` | 开 | 同一会话复用一条长连接，每轮只发新增内容（`previous_response_id`）|
| `fallback` | 开 | 握手失败时这一轮改用 HTTP，而不是直接失败 |

开关存在 magpie 的设置里，没有界面时用命令行：

```
magpie plugin options magpie-plugin-opencode-go-ws                                  # 看
magpie plugin options magpie-plugin-opencode-go-ws '{"websocket":true,"delta":false,"fallback":true}'
```

（magpie 目前只给"订阅型"插件供应商画这些开关；密钥型的卡片里看不到，但值仍然生效。）

## 会话 id（Session-Id）怎么保证不变

opencode 的 Go 网关按会话 id 给请求分后端（会话的 prompt 缓存在哪台机器上），
`previous_response_id` 也只在同一个会话里有效，所以这个 id 必须一轮一轮保持不变。
插件按下面的顺序取，**只要取到就一直是它**：

1. magpie 传来的 `X-Magpie-Session`（magpie 会把 agent 自己的会话头映射成它：
   DSH 的 `x-session-id`、Codex 的 `session_id`、Claude Code 的 session……）；
2. 没有的话，看请求体里的 `prompt_cache_key`（pi-ai / DSH 会把会话 id 放进这里）；
3. 再没有，就用**这段对话的开头**（第一条 user 消息）算一个固定值——和 magpie
   自己给会话算 id 的规则一致；
4. 只有连开头都取不到（空请求）才会用随机值。

同一轮里我们把这个 id 同时用作：握手头 `Session-Id` / `x-opencode-session` 等、
socket 的归属键、以及 `previous_response_id` 的串联依据。**不会在一段对话中途重新生成**。
只有两种情况它会变，而且都是安全的：客户端自己换了会话 id（那就当成新对话，新建连接、
整段重发，绝不混上下文）；或者进程重启（id 重新算出来还是同一个，只是连接是新的，
第一轮整段发）。

## 缓存与断线（实测）

服务端的 prompt 缓存**不挂在连接上**：它按"会话 id + 这段前缀"存在机器上，
连接断了、闲置了都不会把它删掉；断掉的只是"同一条连接里的上一轮回复"这层记忆
（`previous_response_id` 只在同一条连接有效）。

所以断线后的下一轮，插件不会硬套上一个 reply id（那样会被服务端拒），而是**整段重发**；
但前缀仍然命中缓存，只有新增部分算新内容。实测（同一段约 1500 token 的对话）：

| 步骤 | 情形 | cached_tokens |
|---|---|---|
| 第 1 轮 | 建立前缀 | 0 |
| 第 2 轮 | 同一条连接，增量 | 1408 |
| 第 3 轮 | **杀掉插件宿主**（连接必然断）后整段重发 | **1408** |
| 第 4 轮 | 新连接，增量 | 1536 |
| 第 5 轮 | 闲置约 11 分钟后 | **1536** |

结论：**WS 断掉不会让缓存丢失**，闲置十来分钟也还在；真正会让缓存变冷的只有厂商那边的
缓存有效期（与 socket 无关）。断线的代价只是那一轮要多传一段上行，以及要等一次重连。

## 行为细节

- **模型 API 按目录走**：每个模型带上它自己的地址与 SDK 包（`@ai-sdk/openai`、
  `@ai-sdk/anthropic`、`@ai-sdk/google` …）。只有 `/responses` 会走 WebSocket；
  `/messages`、Gemini 的 `/v1beta` 等由插件原样转发。

- **握手**：`wss://…/responses`，带 `OpenAI-Beta: responses_websockets=2026-02-06` 和
  `Session-Id`（以及 `x-opencode-*`）会话头，和 OpenCode 官方客户端一致。
- **首帧**：`{"type":"response.create", ...}`，去掉 `stream` / `stream_options` / `background`。
- **一条会话一条连接**：连接跨轮保留；每轮只在"形状完全对得上"时发增量，
  否则自动整段重发（安全优先，最多白花一次上行）。
- **增量被服务端忘记**：自动换一条新连接整段重发一次，不让这一轮失败。
- **取消**：你在 DSH 里按停止，插件会给服务端发 `response.cancel` 并丢掉那条连接，
  所以下一轮不会读到上一轮残留的半截数据。
- **同会话并发**：正在用的连接不动，第二个请求单开一条私有连接，两边互不打断。
- **空闲**：一条连接 10 分钟没用就换新的；最多同时保留 32 条。

## 看它到底走没走 WS

```
magpie log -n 40
```

或直接看 `%LOCALAPPDATA%\magpie\logs\app.log`，搜 `opencode-go-ws`：

- `WEBSOCKET 101 opencode.ai full session=pc-3f9a1c2d…` —— 走 WS，本轮整段发送
- `WEBSOCKET 101 opencode.ai delta(1 new) session=pc-3f9a1c2d…` —— 走 WS，本轮只发 1 个新条目

行尾的 `session=` 就是这一轮的会话 id 前 8 位：同一段对话连着几轮，它应该**一模一样**；
变了就说明客户端换了会话（或者走了第 3/4 条兜底）。
- `websocket failed (…) -> HTTP` —— 握手失败，本轮退回 HTTP
- `websocket option off -> HTTP` —— 你自己关掉了 WS
- `socket closed by upstream mid-turn` —— 服务端中途断开（回复会是不完整的）

## magpie 的两个边界（不是插件能决定的）

- **供应商的 Headers**：magpie 不把"高级 → Headers"交给插件，插件只能兜底去读
  `providers.json` 里的 `headers`（每 5 秒最多读一次）。用 `magpie provider set … header.X=…`
  设置的通常不会出现在那里，所以这条目前基本无效。
- **请求体设置（Extra body）**：这个由 magpie 在网关层合并进 JSON，所以**自动生效**。

## 测试

```
node test/unit.mjs
```

覆盖 WebSocket 帧的编解码（各种长度、被拆开的包、ping/close）、增量判断（含连续多轮增量）、
首帧字段裁剪、以及"只有 previous_response 相关的错误才算增量失效"。

## 版本

- 0.4.0：按社区包的规范整理结构——入口分为 `opencode.mjs`（OpenCode 1.x / magpie）与
  `opencode2.mjs`（OpenCode 2.x 适配，与社区仓库同源），测试改用 `node:test` 并让
  `bun test` / `node` 都能跑，补上 `repository` / `homepage` 与"和内置实现的区别"一节。
- 0.3.1：供应商显示名改为 **OPG WS**，agent 的选择器不再出现 "OpenCode Go (WebSocket)" 那样占满一行。
- 0.3.0：模型列表改为动态读取（渠道 `/models` + models.dev 目录），支持该渠道的全部模型，
  每个模型带自己的 API、上下文、模态、价格与推理档位；绝不对模型发试探请求；非 OpenAI 端点的
  请求改为原样 HTTP 转发；WebSocket 地址改为从请求本身推导（不再写死一个 base）。
- 0.2.2：socket 打开 TCP keepalive（30 秒），对端悄无声息地消失时能较快发现，而不是让下一轮
  干等到首帧超时；补上缓存/断线的实测记录。
- 0.2.1：会话 id 在客户端不带头时也保持稳定（prompt_cache_key → 对话开头），日志行尾显示
  会话 id 前 8 位，方便核对；补上对应的单元测试。
- 0.2.0：取消时通知服务端并丢弃连接；同会话并发不再打断在途回复；增量被拒自动整段重发；
  修掉每轮泄漏的监听器与"上一轮残留帧污染下一轮"；补上 ping/pong 与空闲连接回收。
- 0.1.x：首版，Responses over WebSocket + 增量 + HTTP 回落。