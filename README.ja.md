# resolog

リソースを起点に CloudWatch のログを追いかけるツールです。名前は resolve + log から。

[![CI](https://github.com/tawAsh1/resolog/actions/workflows/ci.yml/badge.svg)](https://github.com/tawAsh1/resolog/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/tawAsh1/resolog.svg)](https://pkg.go.dev/github.com/tawAsh1/resolog)
[English README](README.md)

たいていのツールは「ロググループをどう tail するか」を解きます
(`aws logs tail`、[lucagrulla/cw](https://github.com/lucagrulla/cw)、StartLiveTail)。
resolog はその手前の問い、「このリソースは結局どのログを見ればいいのか」を解きます。
解決したストリームは docker-compose のように色分けして1つに混ぜて流します。

いちばんの使いどころは Step Functions の実行 ARN を渡すパターンです。ステートマシン本体に加えて、
その実行が走らせた Lambda・Batch・ECS のタスクのログまでまとめて tail します。

## インストール

```sh
brew tap tawAsh1/tap
brew install --cask resolog
```

Go でも入ります。

```sh
go install github.com/tawAsh1/resolog/cmd/resolog@latest
```

[Releases](https://github.com/tawAsh1/resolog/releases) にビルド済みバイナリもあります。
ビルドプロベナンス署名つきなので検証できます:

```sh
gh attestation verify resolog_*.tar.gz --repo tawAsh1/resolog
```

## 使い方

実際にログを取るバックエンドは標準の AWS 認証情報チェーンを使います。デフォルトのバックエンドは
`live`(StartLiveTail)です。

```sh
resolog log-group:/aws/lambda/my-fn                 # リアルタイムに tail
resolog --backend poll -f log-group:/my/group       # 履歴を出してから追従
resolog --backend poll --since 1h --sort -t sfn-execution:<実行ARN>   # 完了した実行を時刻順で
resolog --backend poll --since "2026-07-05 09:00" --until "2026-07-05 10:00" --filter '?ERROR ?WARN' log-group:/my/group   # 窓を絞ってサーバー側でフィルタ
resolog --output json log-group:/my/group | jq .message               # 機械可読。1行1 JSON オブジェクト
resolog --fields level,msg log-group:/my/group                        # 構造化ログからこのフィールドだけ表示

resolog arn:aws:ecs:us-east-1:123:task/prod/abc123  # 生 ARN をそのまま貼れる(スキーム不要)

resolog ls sfn-execution <ステートマシンARN>        # 実行を一覧して選ぶ
resolog ls batch-job <キュー>
resolog ls ecs-task <クラスタ>
resolog ls log-group /aws/lambda/

resolog pick --backend poll --sort sfn-execution <ステートマシンARN>   # 一覧から選んでそのまま tail
```

`pick` は `ls` と同じ一覧から対話的に1つ選んで、そのまま tail します。

fzf が入っていれば fzf で、なければ番号プロンプトで選びます。

フラグを先に、そのあとに `<スキーム> [フィルタ]` を書きます。

参照は生のリソース ARN、`<スキーム>:<残り>`、またはロググループ名そのままです。

生 ARN はサービス名で振り分けられるので、そのまま貼れます。

スキームは `log-group`、`sfn-execution`、`sfn-state-machine`(最新の実行を tail)、`batch-job`、`batch-queue`(キューのアクティブなジョブ全部)、`lambda`、`ecs-task`(コンテナごとに1ストリーム)、`ecs-service`(サービスのタスク全部)、`codebuild`(ビルド ID/ARN かプロジェクト名)、`cfn-stack`(CloudFormation スタックがログするもの全部)です。

| フラグ | 説明 |
| --- | --- |
| `--backend live\|poll` | `live`(StartLiveTail、既定)または `poll`(FilterLogEvents、履歴) |
| `-f` | 新規イベントをポーリングし続ける(poll バックエンド) |
| `--since` | この時刻以降のイベントだけ取得する。相対時間(`10m`、`1h30m`)か絶対時刻(RFC3339、`2026-07-05 09:00`、`15:04`) |
| `--until` | この時刻以前のイベントだけ取得する。`--since` と組み合わせて窓にする。書式は `--since` と同じ |
| `--filter` | CloudWatch Logs のフィルタパターン。サーバー側で適用される(両バックエンド共通) |
| `--grep` | クライアント側の正規表現。メッセージがマッチしたイベントだけ表示する |
| `--output text\|json` | `json` は 1 行につき 1 つの JSON オブジェクト(`{"time","group","stream","label","message"}`)を出力する。`-t` と `--no-color` は無視される |
| `--fields` | JSON メッセージから表示するフィールドをカンマ区切りで指定する(`log.level` のようなドット区切りで入れ子も可)。text 出力専用。JSON でない行はそのまま表示される |
| `--sort` | poll 専用。全ストリームをまたいで時刻順にバッファして出力する(下記「並び順」参照) |
| `-t` | タイムスタンプを表示する |
| `--no-color` | 色つき出力を無効化する |

`--filter` と `--grep` は組み合わせられます。

`--filter` は CloudWatch から届く時点で絞り込み、`--grep` はさらに表示する時点で絞り込みます。

`--fields` と `--grep` を併用すると、`--grep` は抽出後の表示内容にマッチします。

## 並び順

既定では **到着順**(ソースをまたいで1つに混ぜる、`docker compose logs` と同じ)。別ストリーム間は
時刻順になりません。

`--sort`(poll・完了済みリソース専用)は全部バッファして、**各リソース自身が報告した時計**で
時刻順に出します。正直な注意点:

- リソース間で時計はズレる。resolog はリソース間の因果順を主張しません。
- CloudWatch の ingest は遅れるので、完了したタスクの最後の行(失敗時のスタックトレース等)が
  遅れて届き、窓から外れることがあります。
- グループ全体のソース(group 指定で tail した Lambda 等)は、窓内の**別の起動**のログを含むことがあります。
- `--sort` は取得完了まで出力しません。Ctrl-C 時はそこまでの整列済み分を flush します。
- `--sort` は全部メモリに溜めます。メモリ枯渇を避けるため `--sort-max` 件(既定 100万)を超えると
  エラーになります。`--since`/`--until` で範囲を絞ってください。

ライブ出力(届いたばかりの最新行)は意図的に並べ替えません。`--sort` を付けなければ、どれだけ
tail してもメモリは一定(1ページずつ)です。

## ライブラリとして

resolog はライブラリでもあり、CLI はその一利用者にすぎません。
詳しくは [パッケージドキュメント](https://pkg.go.dev/github.com/tawAsh1/resolog) を。

```go
res, _ := sfn.New(sfnClient, sfn.WithBatchResolver(batch.New(batchClient))).
	Resolve(ctx, executionARN)
sink := resolog.NewRenderer(os.Stdout, true, false)
resolog.Tail(ctx, res, livetail.New(logsClient), sink)
```

## 状態

v0、まだ初期段階です。

resolver と backend はすべて実装・テスト済みです。

本番の AWS 環境でも実際に動かして使えることを確認しています。

[batchkoi](https://github.com/tawAsh1/batchkoi) のログ tailer を切り出したものです。

## ライセンス

MIT
