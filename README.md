# mirrativ_comment_writer

Mirrativの配信からコメントを取得し、HTML5コメジェネ互換の`comment.xml`に追記するシンプルなCLIです。  
Mirrativの配信URL/ユーザーURL/IDを受け取り、初期コメントを取得した後にWebSocketでリアルタイム購読します。

## 使い方

```
cargo run -p mirrativ_comment_writer --release
```
起動後、配信URL/IDと`comment.xml`のパスを順にプロンプトで入力できます（もちろん従来どおり位置引数で渡すことも可能）。

主なオプション:
- `INPUT` (必須・位置引数): ライブURL / broadcast URL / ライブID / ユーザーURL / ユーザーIDのいずれか。
- `COMMENT_XML` (必須・位置引数): HTML5コメジェネが参照する`comment.xml`のパス。
- `--max-entries` (既定1000): これを超えたら古いコメントを削除。
- `--keep-after-trim` (既定100): トリム時に残す最新コメント数。
- `--include-join` (既定false): 入室メッセージ(t=3)もcomment.xmlに書く。

※棒読みちゃんへの送信はデフォルトで有効（127.0.0.1:50001、TCP/リモート受付ON前提）。新規コメントのみ読み上げます。

`comment.xml`はルート`<log>`に`<comment>`を追記する形で書き込み、`handle`は空でも必ず出力します。
