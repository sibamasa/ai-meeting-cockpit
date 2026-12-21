# AI Meeting Cockpit（日本語 README）

[![CI](https://github.com/sibamasa/ai-meeting-cockpit/actions/workflows/ci.yml/badge.svg)](https://github.com/sibamasa/ai-meeting-cockpit/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](./pyproject.toml)

**[English README is here (README.md)](./README.md)**

複数 AI による共同思考において、**人間主導の制御と決定論的な安全境界**を検証するための **ローカルファースト型・複数 AI 会議コックピット** です。

> **現在のステータス**：実験的な研究プロトタイプ／リファレンス実装（Stage A の安全境界を実装済み・Python 標準ライブラリのみで 72 本のユニット／境界故障テスト全 PASS。Stage B の熟議プロトコルへ進行中）。

---

## このプロジェクトが解こうとしている課題

複数の AI を同じ議論の場に同席させると、運用上の安全境界なしではすぐに以下の問題が起きます。

- **暴走ループと想定外の従量課金**：AI 同士の無限反論や、意図しない API キー課金へのフォールバック。
- **早すぎる収束と旧前提の上書き**：遅れて届いた古い前提の回答が現行の決定を上書きしたり、「未確認の沈黙」が「同意済み」と誤認されたりする。
- **案件間の混線と記憶の汚染**：別案件の履歴・スレッド・グローバルメモリが混ざる。
- **障害時の二重送信**：タイムアウトやクラッシュ後に送達可否が不明なまま自動再送してしまう。

**AI Meeting Cockpit** は、絶対に緩めない安全壁（**外ハードロック**）と、共同思考の文脈制御（**内可変弁**）を分離して設計しています。

1. **手元メモと送信確定の分離**：思いつきを何回メモしても AI は起動せず、「送信」で確定した版（`context_revision`）だけを明示的に渡します。
2. **1 回上限の自動異議確認（挙手パターン）**：主担当 AI の回答完了を起点に、**OpenAI Codex CLI（`codex exec`）** が構造化スキーマ（`app/review_schema.json`）で **1 回だけ** 異議確認を行います。異議がなければ静かに通過し、制約違反があれば根拠付きで挙手します。**挙手から AI 同士の自動反論へは連鎖させません。**
3. **決定権の人間固定（Owner 採択のみ）**：正本ボード（`/adopt`）への採択権限は認証済み Owner セッションのみ。AI が決定事項を自動で書き換えることはありません。
4. **追加従量課金 API キーの遮断**：サブプロセス環境から従量課金 API キー環境変数（`OPENAI_API_KEY`, `CODEX_API_KEY`, `GEMINI_API_KEY` 等）を除去し、Codex は ChatGPT 認証固定＋メモリ隔離（`--disable memories -c forced_login_method="chatgpt"`）で起動します。

---

## スクリーンショット

### Codex の自動異議挙手と根拠詳細パネル
![Codexの自動異議挙手と根拠パネル](./docs/images/cockpit-handup.png)

### 統合会議ストリームと Codex 直接質問
![会議ストリームとCodex直接回答](./docs/images/cockpit-main.png)

### Owner 専用・決定事項ボード
![決定事項ボードパネル](./docs/images/cockpit-board.png)

---

## Stage A で検証済みの主な安全境界

コアサーバー・状態機械・**72 本の自動テスト** はすべて **Python 3.11+ の標準ライブラリのみ** で動作します（外部ランタイム依存ゼロ）。

- **起動／停止の直列化ゲート**：停止とプロセス起動（`Popen`）の競合を排除し、停止確定後のフォールバック起動ゼロを保証。
- **発注前・永続予算予約**：`room_budget` を外部呼び出し前に予約し、停止・再開・サーバー再起動をまたいで消費カウンタを保持。
- **永続 `delivery_unknown` レーン隔離**：送信開始後の曖昧失敗・タイムアウト・クラッシュ時は送達不明としてレーンを永続保留し、再起動や epoch 更新だけで自動解除せず Owner の明示復旧を要求。
- **UI 接続期限（Lease）保留**：UI ハートビート切れ時は次の自動発注を保留し、単なる再接続だけでは自動再開させない。
- **単一原本ストア原子書込＆OS ロック**：部屋・発注・回答・レビュー・外部セッション紐付けを `cockpit_state.json` へ原子的に確定し、Windows（`msvcrt`）／Linux・macOS（`fcntl`）両対応の排他ロックで二重起動を防止。
- **Owner セッション保護**：重要操作（`/adopt`, `/resume`, `/resolve-delivery-unknown`, `/api/ui/heartbeat`）は起動時ワンタイム URL → `HttpOnly; SameSite=Strict` Cookie ＋ CSRF ヘッダ（`X-Cockpit-Owner-Token`）で保護。実験部屋および `--experiment-no-adopt` 起動時は `/adopt` を無条件で HTTP `403` 拒否。

詳細な設計と故障境界一覧（`F01`〜`F10`）は [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) を参照してください。

---

## クイックスタート（模擬モード：API キー・外部ツール不要）

Python 3.11 以上があれば、**Windows / macOS / Linux** のどれでも 1 分でテスト実行とローカル画面起動が可能です。

### 1. クローン＆ 72 本テスト実行

```bash
git clone https://github.com/sibamasa/ai-meeting-cockpit.git
cd ai-meeting-cockpit

python -m compileall -q app core sidecar scripts tests
python -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
```

*(Linux / macOS では `python3` を使用してください。)*

### 2. ローカルサーバー起動

**クロスプラットフォーム起動（Linux / macOS / Windows）：**
```bash
python app/server.py --host 127.0.0.1 --port 8765
```

**Windows PowerShell ヘルパー（ワンタイム Owner URL を自動でブラウザ起動）：**
```powershell
.\run_cockpit.ps1 -OpenBrowser
```

起動すると標準出力に 1 回限りの Owner URL が表示されます。ブラウザで開くと、外部 AI 未接続のまま案件切替・手元メモ・模擬ターン・異議挙手・停止／再開・ボード採択まで体験できます。

---

## 実 AI 接続（任意・公式経路のみ）

GUI 自動操作や非公式トークン抽出は行わず、公式インターフェースのみを使用します。

1. **OpenAI Codex CLI（自動レビュー＆直接参加）**
   - 公式 Codex CLI を導入し ChatGPT アカウントでログイン（`codex login status`）。
   - `app/live_adapters.py` が `PATH` / `CODEX_EXE` / Windows 標準インストール先から自動検出し、API キー環境変数を除去・メモリ隔離したうえで構造化 JSON 出力（`app/review_schema.json`）で実行します。
2. **Antigravity App 公式 Sidecar（主担当ブリッジ）**
   - `python sidecar/install_sidecar.py` で公式 Sidecar マニフェストを登録し、公式 `agentapi` 経由のみで通信します。

---

## OpenAI Codex（CLI / Cloud）との開発連携

- リポジトリ直下の [AGENTS.md](./AGENTS.md) に、検証コマンド・UI 2 段階ゲート・安全不変条件を明記しているため、Codex Cloud / Codex CLI からそのまま安全にタスク実行・PR 作成ができます。
- コアテストは標準ライブラリのみで完結するため、Codex Cloud の Linux 環境でも `pip install` なしで以下のテストコマンドをそのまま設定できます：
  ```bash
  python3 -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
  ```

---

## 関連ドキュメント・ライセンス

- 設計詳細・故障境界マトリクス：[docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md)
- 段階別ロードマップ（Stage A → B → C）：[docs/ROADMAP.md](./docs/ROADMAP.md)
- 次期コア試作・詳細仕様書（日本語原典）：[docs/next_core_prototype_spec_and_roadmap.md](./docs/next_core_prototype_spec_and_roadmap.md)
- エージェント＆開発ルール：[AGENTS.md](./AGENTS.md)
- ライセンス：[Apache License, Version 2.0](./LICENSE)
