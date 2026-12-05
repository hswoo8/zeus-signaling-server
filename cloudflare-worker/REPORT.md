# Track C-2 완료 보고 · 2026-12-04

공개 PLAY는 3인 자유 전투 `ffa3` 한 큐를 사용한다. 3명이 차면 즉시 릴레이로 시작한다. 기본 5초 뒤 2명은 봇 1명과 릴레이로, 1명은 봇 2명과 단말 `local_ai`로 배정된다. 후자는 RoomDO를 만들지 않는다. 수동 1:1의 생성·목록·참가·결과·재대전은 기존 소켓에서 동작하고, 손님은 `/ws?room=<4자리>`로도 같은 풀의 친선방에 들어갈 수 있다.

## API 및 저장소

| 경로 | 구현 |
| --- | --- |
| `GET /route`, Railway 호환 `POST /route` | Blue/Green/Canary를 채널·버전 범위·호환 튜플·활성 상태·가중치로 선택한다. WSS/HTTPS 주소 쌍, 정책 요약, 5초 캐시 기한을 반환한다. |
| `GET /app-policy` | `ok`, `soft_update`, `multiplayer_grace`, `hard_update` 네 상태를 반환한다. 정책 기본값은 OFF, 유예는 48시간이다. 활성화 시 실제 공개 확인 시각과 24~48시간을 지정한다. 유예 중 구버전은 같은 버전끼리만 매칭하며 기한 뒤에도 싱글은 유지한다. |
| `/match`, `/ws` | 신규 멀티 차단 시 HTTP 426과 JSON `UPDATE_REQUIRED`를 반환한다. 이미 열린 로비, 대기열 배정, 새 라운드와 재대전에서도 정책을 재확인한다. 진행 중 라운드는 결과를 처리할 수 있다. |
| `GET/PUT /admin/config`, `/admin/routes`, `/admin/policy` | Worker의 Bearer secret으로 인증한다. 각 설정은 기존 MatchmakerDO SQLite의 `server_config`, `route_slots`, `app_policy`에 보존한다. 세 슬롯은 한 트랜잭션으로 교체한다. |

## 로컬 검증

| 실행 명령 | 결과 |
| --- | --- |
| `npm run typecheck` | TypeScript strict 통과 |
| `npm test` | 22개 통과, 실패·건너뜀 0개. 기존 13개 시나리오의 공개 매칭 기대값을 3석 계약에 맞췄고 C-2 시나리오 9개를 추가했다. |
| `npx wrangler deploy --dry-run --outdir .wrangler/c2-dry-run` | Wrangler 4.170.0, 66.62 KiB / gzip 16.72 KiB. `MATCHMAKER`와 `ROOMS` 두 기존 SQLite DO 바인딩을 확인했다. |

로컬 workerd에서 서로 다른 두 런타임이 같은 SQLite 디렉터리를 열어 관리자 설정, 슬롯 3개, 정책을 복구했다. 실시간 유예 경계를 지나 실제 WebSocket 업그레이드가 거절되는 것과, 이미 시작된 방의 중계·결과가 이어지는 것을 확인했다. 테스트에서 Oracle 예시 주소로 바꾸자 새 GET/POST 라우팅 응답은 그 주소 쌍을 반환했고 기존 로컬 방은 계속 메시지를 전달했다.

## 운영 전환 절차

1. **Blue/Green.** 기존 슬롯 문서를 저장하고 대상 풀의 튜플, HTTPS/WSS, 결과 처리를 확인한다. Canary에 일부 채널·가중치를 배정한 뒤 세 슬롯을 한 번에 PUT해 신규 배정을 옮긴다. 기존 방·좌석은 원래 호스트를 유지한다. 실패하면 이전 문서를 복원하고 양쪽에서 이미 시작된 방을 끝까지 정산한다.
2. **Cloudflare → Oracle.** 동일한 서버 프로토콜과 TLS를 제공하는 Oracle VM용 DNS 이름을 먼저 준비한다. 앱이 알고 있는 라우터 이름을 유지하며 슬롯의 WSS·HTTPS 주소를 교체한다. 라우터 DNS도 옮길 경우 양쪽 설정과 쓰기 소유권을 맞추고, TTL·라우트 캐시·예약 좌석·진행 중 경기와 결과를 모두 소진한 뒤 이전 호스트를 종료한다. 세부 절차는 [아키텍처 및 운영 가이드](../../docs/architecture/cloudflare-free-server-v1.md)에 있다.

검증 범위는 로컬 Worker, SQLite 및 WebSocket이다. 실제 Cloudflare·Oracle 배포, DNS 변경, Android 기기 검수와 Git 커밋은 수행하지 않았다. 서버 소스는 [src](src/), 검증 코드는 [test](test/)에 있다.

## Track C v1 검증 기록 · 2026-12-03

The Cloudflare Worker and both SQLite-backed Durable Object bindings are packaged for a separate Beta pool. Solo PLAY returns a seeded bot roster for local simulation. A match with two or more humans gets a hibernating WebSocket relay. Manual 4-digit rooms keep the existing socket throughout create, join, battle, result and rematch.

### Delivered

| Artifact | Absolute path |
| --- | --- |
| Worker, room and matchmaking source, lockfile, Wrangler config and tests | `/Users/user/Westwind-CMUX-Handoff/BeerRock/signaling-server/cloudflare-worker/` |
| Architecture, packet examples, Free-plan budget and deployment guide | `/Users/user/Westwind-CMUX-Handoff/BeerRock/docs/architecture/cloudflare-free-server-v1.md` |
| This report | `/Users/user/Westwind-CMUX-Handoff/BeerRock/signaling-server/cloudflare-worker/REPORT.md` |

The Westwind checkout's empty server gitlink now hosts a sparse, detached worktree at its pinned revision `0feeceb`. The Worker directory is the only change in that server worktree. The architecture guide belongs to the parent repository.

### Local verification

| Command | Final result |
| --- | --- |
| `npm ci --no-audit --no-fund` | Clean install from the lockfile with Node 26.4.0 and npm 11.17.0 |
| `npm run typecheck` | TypeScript 5.9.3 strict check passed |
| `npm test` | 13 passed, 0 failed, 0 skipped. Three policy tests and ten integration tests using Wrangler's local workerd harness and actual WebSocket connections |
| `npx wrangler deploy --dry-run --outdir .wrangler/dry-run` | Wrangler 4.170.0 bundled 44.17 KiB, 11.30 KiB gzip. Both DO bindings resolved |

Integration checks covered full 1v1 and four-human FFA, solo and partial bot backfill, cancel/disconnect, duplicate PLAY, sender exclusion and bot actor ownership. Both Durable Object classes survived explicit local hibernation with connected sockets. Other checks covered compatibility and capacity gates, countdown, P2P failure arbitration, stale rematch packets, frame size, reconnect at full capacity, token reuse rejection, no-show expiry and final room cleanup.

The final solo FFA run received `match_ready` **5,006 ms** after sending PLAY with the configured **5,000 ms** deadline. The test found zero RoomDO instances for that match. Alarm scheduling, delivery and client startup determine the additional end-to-end latency. The Free-plan concurrency numbers in the guide are quota calculations. Production latency, traffic capacity and the Cloudflare bill require live measurements.

### Handoff

The deployment guide targets a new Workers Free Beta candidate. Cloud deployment, device gameplay, client integration, Railway cutover and billing changes remain separate operational steps. No Git commit or Android build/install/launch was performed. Product code and UI prototype directories were outside Track C.


The requested summary and absolute paths were sent with cmux. The CLI confirmed workspace:28 / surface:71 and the destination displayed the Track C item in its message queue.
