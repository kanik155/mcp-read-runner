# mcp-read-runner

複数のアカウントにまたがる MCP ツールの読み取りを、Node.js でまとめて実行するライブラリです。同じアカウントのリクエストは順番に処理し、別のアカウントは最大4つまで並行して処理します。

たとえば、2つの受信箱を調べている途中で片方の読み取りに失敗したとき、取得できなかった状態を「新着なし」と区別できます。失敗したアカウントの続きは止め、もう片方のページは最後まで取得できます。

## 試す

Node.js 22 以降で動きます。サンプルはメモリ上の架空の受信箱を使うため、パッケージの追加や外部サービスへの接続は不要です。

```sh
node examples/inbox.mjs
node --test
```

[サンプル](examples/inbox.mjs) では2つの受信箱に計3件の問い合わせを行います。うち1件は重複しているので、最初の呼び出しは2回です。1回の処理で各受信箱を1ページずつ進め、次の処理では残った1ページだけを読みます。

```text
Initial requests { requested: 3, executed: 2, reused: 1, complete: true }
Step 1 partial 2 new reads
Step 2 complete 1 new reads
north Design review / Launch plan / Feedback
south Release notes / Bug triage
```

## 接続済みの MCP クライアントを使う

接続先ごとに `callTool` を持つクライアントとツール名を固定します。以下の `northClient` と `southClient` は呼び出し元で接続済みとします。

```js
import { createReadSession } from './index.mjs';

const session = createReadSession({
  north: { account: 'north', client: northClient, name: 'list_messages', readOnly: true },
  south: { account: 'south', client: southClient, name: 'list_messages', readOnly: true },
});

const result = await session.read([
  { tool: 'north', args: { limit: 20 } },
  { tool: 'south', args: { limit: 20 } },
]);

for (const record of result.records) {
  if (record.status === 'success') {
    const page = session.decode(record.id);
    console.log(record.tool, page.content.length);
  } else {
    console.warn(record.tool, record.status);
  }
}
```

`readOnly: true` は呼び出し元が読み取り専用と確認したツールに付けます。認証とアクセス制御は接続先とクライアントが担います。アカウントの境界ごとに異なる `account` を割り当ててください。

## 取得の進み方

| 操作 | 挙動 |
| --- | --- |
| `read` | 最大48件の要求を送信前に一括検証します。同じセッションでツール、アカウント、引数、スナップショットが一致すると、前の結果を再利用します。 |
| `readPhase` | 最初の取得に名前を付けて記録します。同じ名前で条件を変えるとエラーになります。 |
| `registerStreams` | 初回の結果にページ取得の条件を結び付けます。カーソル方式とオフセット方式に対応します。 |
| `advance` | 指定した読み取り回数またはページ数まで進めます。`partial` なら続きから再開できます。カーソルの循環や進まないオフセットは `failed` になります。 |
| `summary` | 未取得のページ、失敗した処理、取得済みの結果 ID を確認できます。本文は `decode(id)` で取り出します。 |

`read` の `coverage.complete` は依頼した呼び出しの成否を表します。登録した全ページの取得が終わったかどうかは `summary().registeredStreamsComplete` で確認します。明示的な終端情報がないページは、完了と判定しません。

## 設計と制約

- [読み取り処理](src/read-run.mjs) は重複する要求をまとめ、呼び出し元には元の依頼順で結果を返します。失敗した要求を自動で再送しません。
- [ページ取得](src/read-collector.mjs) は元の検索条件とページの進行状況を保持します。`readPhase` と `advance` では、接続先での読み取りに失敗すると、そのアカウントの後続処理を止めます。
- 長い結果は `openView` と `view` で分割できます。呼び出し元が `acknowledgeView` で受け取りを確認した位置まで進むため、途切れた断片を再取得できます。
- 引数と結果はセッション内のメモリに保持します。再開できるのは同じセッションの存続中です。利用者や権限、処理の目的が変わる場合は新しいセッションを作ります。
