# 分析: marketplace-lakehouse-reference

- 更新日: 2026-12-27
- 対象: `26a8880`
- 結論: 不正データを理由つきで分ける流れが明快で、テスト 120 件が CI で通る。一番の弱点は、デモの売上が実行する PC の時刻設定で変わり、在庫切れの危険が 1 件も映らないこと。

このファイルは、改修の前に読む指針と問題点の一覧です。数字の推移は [metrics.csv](metrics.csv)、リポの概要は [README](../README.md) にあります。コードは動かしていません。見本データの件数と金額は、`data/samples/` を同じ規則で数え直した値です。

## 指針

- 不正データの判定は `src/marketplace_lakehouse/silver.py` にだけ書く。`gold.py` や `app/` で行を捨てて直さない。隔離の理由を足したら、同じ PR で `silver.py` の先頭の説明・`README.md` の表・`docs/architecture.md` の表・`notebooks/02_validation.py` の一覧も直す(ノートブックの一覧には、今も `DUPLICATE_INVENTORY` が無い)。
- 日付は UTC で区切る。テストは `tests/conftest.py` で UTC に固定してあるが、`run_pipeline.py` は固定していない(R1)。日付をまたぐ処理を足すときは、PC の時刻設定に頼らない。
- 表に列を足すときは、古い `data/delta/` が残った状態での再実行も確かめる。書き込みはどれも `mode("overwrite")` だけで、列の変更を許す指定が無い。列が増えると古い表への上書きが失敗する見込み(未確認)。
- `pyproject.toml` の `pyspark<4` と `delta-spark<4` を外さない。Silver は「数に直せない値は NULL になる」ことを隔離の合図にしている。Spark 4 では例外になる、と同じファイルのコメントにある。上げる判断は #26 で行う。
- 名前に `characterization` が付くテストは、今の動きを写しただけで、望ましい仕様ではない(`tests/test_gold.py`・`tests/test_quality.py`)。仕様を決めて変えるときは、テストも一緒に書き換えてよい。
- Databricks 側(`notebooks/`・`app/databricks_client.py` の SQL)は、実物で動かした記録が無い。直しても「動く」と書かない。まず `run_pipeline.py` と `streamlit run app/main.py` の手元の経路を良くする。
- PR の前に、`pytest tests/`・`ruff check .`・`ruff format --check .` を手元で通す。CI の `lint` は、R8 が終わるまで緑でも何も調べていない。

## 観点別の評価

| 観点 | 評価 | 根拠 |
|---|---|---|
| 目的と構成 | 注意 | 取込み・検証・集計が 1 層 1 ファイルに分かれ、46 ファイルと小さい。ただし見本データの商品 20 個は全部「危険なし」になり、在庫切れを早く見つけるという目的をデモで見せられない(R2) |
| 正しさとテスト | 注意 | main の CI で 120 件成功、約 2 分(2026-12-19 の実行ログ)。テスト 1,598 行に対しコード 1,803 行。一方、層をつなぐ `process_*` と `run_pipeline.py` を呼ぶテストは 0 件(R3)。検証をすり抜ける値もある(R5) |
| 進み方 | 注意 | 2026-12-13〜19 に 11 本をマージし、その後は 0 本。open の PR は 3 本で、#48 と #49 は 2026-12-13 から待っている。open の Issue は 2 件だが、#24 は 56 行の受け箱(R8) |
| 文書 | 注意 | 課題・成功基準・範囲外が README に明記され、Databricks 側は未検証と書いてある。ただし `notebooks/04_technical_evaluation.py` は「全部検証済み」と書く(R7)。テスト数やファイル一覧も古い(R9) |

補足: 受け箱 #24 は 56 行のうち 55 行が未チェックだが、20 行はマージ済みの PR(#38〜#47、#50〜#53)で手当て済みと読める。残りを選ぶ前に、この 20 行にチェックを入れるとよい。在庫がマイナスの商品をどう判定するかの仕様も、#24 で未決定のまま。今は、売上が無ければ在庫がマイナスでも `NORMAL` になる(`tests/test_gold.py` の 255 行目)。

## 改善点

### R1 手元の実行でも日付を UTC で区切る

- 優先: 高
- 観点: 正しさとテスト
- 状態: 未着手
- 根拠: `run_pipeline.py` の `build_spark` は時刻帯を指定しない。`gold.py` の `build_daily_revenue` は `to_date` で日付に分けるので、結果は PC の時刻設定で変わる。見本の有効な注文 176 件のうち 52 件は、UTC と日本時間で日付が違う。最後の日の売上は UTC なら 176,400 円、日本時間なら 128,400 円。README の画面写真 `docs/assets/dashboard.png` は 128,400 円で、日本時間の値と一致する
- 直し方: `build_spark` に `tests/conftest.py` と同じ `spark.sql.session.timeZone` = `UTC` を足し、画面写真を撮り直す
- 完了条件: `TZ=UTC` と `TZ=Asia/Tokyo` のどちらで実行しても、`daily_revenue.parquet` の行と金額が同じになる
- Issue: なし(#24 の時刻帯の行はテスト側だけで、#39 で対応済み)

### R2 在庫リスクの表を説明どおりにし、危ない商品が映る見本にする

- 優先: 高
- 観点: 目的と構成
- 状態: 未着手
- 根拠: `app/main.py` の表は「在庫が 7 日分より少ない商品」と説明するが、絞り込みが無く全商品を出す。画面写真でも `NORMAL` だけが並ぶ。見本データでは商品 20 個が全部 `NORMAL` で、危険な商品は 0 個。`docs/workshop.md` の 130 行目は「CRITICAL と HIGH の行を指し示す」と案内するが、指す行が無い。また「Revenue Today」は今日ではなく、データの最後の日の売上(`app/databricks_client.py` の 96 行目)
- 直し方: `CRITICAL` と `HIGH` に絞る関数を、`app/load_error.py` のように Streamlit に頼らないファイルに置く。`generate_inventory` が在庫の少ない商品を必ず入れるようにし、`data/samples/inventory.csv` を作り直す。売上の見出しには対象の日付を出す
- 完了条件: 見本データで `CRITICAL` と `HIGH` が 1 個以上あり、表に `NORMAL` が出ないことを確かめるテストがある。画面に売上の日付が出る
- Issue: なし

### R3 見本データで最初から最後まで通すテストを足す

- 優先: 高
- 観点: 正しさとテスト
- 状態: 未着手
- 根拠: `tests/` に `process_orders`・`process_inventory`・`process_price_events`・`run_pipeline` を呼ぶ行が無い。テストは層ごとに手で作った行を使うので、保存先の取り違えや層の間の列のずれは CI で見つからない。README の「v1 scope」も、動かさずに読んで確かめたと書いている
- 直し方: `tests/test_run_pipeline.py` を足し、出力先を `tmp_path` に差し替えて `run_pipeline.main` を 2 回続けて呼ぶ。`main` は最後に Spark を止めるので、共有の `spark` を壊さないよう、処理の部分を関数に分ける。R1 と R2 の後にすると、期待値を書き直さずに済む
- 完了条件: 件数を確かめるテストが CI で通る。今の見本なら、注文は 200 件が有効 176・隔離 24、価格は 60 件が有効 49・隔離 11。2 回目も同じ件数で、保存先を 1 つ変えると落ちる
- Issue: #24(同じ題材の行がある)

### R4 `merge_upsert` に、空のキーと重複したキーを断らせる

- 優先: 中
- 観点: 正しさとテスト
- 状態: 未着手
- 根拠: README は「同じ束を 2 回流しても表は変わらない」を一番の特長に挙げる。だが `src/marketplace_lakehouse/delta_ops.py` の `merge_upsert` は、キーの列があるかしか見ない。照合は `=` なので、キーが NULL の行はどれとも一致せず、流すたびに増えるはず。最初の 1 回は照合せずに書くので、重複もそのまま入る。どちらのテストも無い(動かしての確認はしていない)
- 直し方: 書く前に NULL のキーと重複したキーを数え、あれば件数を添えて `ValueError` にする。確認のために入力を 1 回余分に読むことを、関数の説明に書く
- 完了条件: NULL のキーと重複したキーのテストが、最初の作成と 2 回目以降の両方で `ValueError` になり、表が変わらない
- Issue: #24(同じ題材の行がある)

### R5 数でない価格と、販路の無い注文を Silver で扱う

- 優先: 中
- 観点: 正しさとテスト
- 状態: 未着手
- 根拠: `silver.py` の価格の検査は「NULL か 0 以下」だけ。Spark では文字の `NaN` や `Infinity` も小数に直せて、0 以下にもならないので、有効な行に入り売上の合計を壊す(動かしての確認はしていない)。また `channel` には規則が無い。見本では有効な注文のうち 2 件、42,000 円分の `channel` が空で、合計には入るが、`app/main.py` の販路別グラフは空の列を落とすため、合計と合わなくなる見込み
- 直し方: 注文と価格の検査に `NaN` と無限大を足し、今ある `INVALID_PRICE` などの理由で隔離する。`channel` が空の注文は売上としては正しいので、隔離せず `unknown` に置き換える
- 完了条件: `NaN` と `Infinity` の行が隔離されるテストと、`channel` の無い注文が `unknown` で残るテストがある
- Issue: #24(`NaN` の行だけ。`channel` の行は無い)

### R6 壊れた JSON の行を、専用の理由と原文つきで隔離する

- 優先: 中
- 観点: 正しさとテスト
- 状態: 未着手
- 根拠: Bronze は壊れた行の原文を `_corrupt_record` に残すようになった(#47)。だが `silver.py` はこの列を読まず、隔離の表にも渡さない。壊れた行は全部の列が空なので、注文なら `MISSING_ORDER_ID` に混ざり、調べる人は原因も原文も分からない
- 直し方: 注文と価格の判定の先頭に `CORRUPT_RECORD` を足し、隔離の表に `_corrupt_record` を渡す。列の無い入力(今のテスト)でも動くようにする。隔離の表の列が増えるので、指針の「列を足すとき」を守る
- 完了条件: 壊れた 1 行を入れると、理由が `CORRUPT_RECORD` で原文が入った隔離の行が 1 件できるテストがある
- Issue: #24(同じ題材の行がある)

### R7 Databricks 側の「検証済み」を README に合わせる

- 優先: 中
- 観点: 文書
- 状態: 未着手
- 根拠: README は Databricks 側を「動くとは主張しない」と書く。一方 `notebooks/04_technical_evaluation.py` は 119 行目で「All criteria verified ✅」と書くが、中身は件数を表示するだけで、外れても止まらない。`app/databricks_client.py` は `gold.daily_revenue` など 3 つの表を名前で読むが、ノートブックはファイルの場所に保存するだけで、表を登録する処理がリポに無い。手順どおりに進めても、画面は表を見つけられない見込み
- 直し方: ノートブックの見出しを「確認の手順」に変え、期待値のある所は `assert` にする。`gold` の 3 つの表を登録する手順を `notebooks/03_business_metrics.py` に足し、未検証と書く。`docs/architecture.md` の 111 行目にも未検証と添える
- 完了条件: `git grep 'All criteria verified'` が 0 件。`app/databricks_client.py` が読む 3 つの表に、対応する登録の処理がある
- Issue: なし

### R8 CI の lint を有効にする PR #48 を入れる

- 優先: 中
- 観点: 進み方
- 状態: 未着手
- 根拠: `.github/workflows/quality.yml` の `lint` は `run-lint: false` と `run-tests: false` で、何も調べずに緑になる。直す PR #48 は 1 行の変更で、チェックは 3 つとも成功している。わざと違反を入れると落ちることも、コメントに記録がある。2026-12-13 から待っていて、本文に「人が判断する」とある
- 直し方: 人が PR #48 を見てマージする。`pyproject.toml` には black の設定も残っているので、整形は ruff に決めて `[tool.black]` を消す
- 完了条件: main の `quality.yml` が `run-lint: true` で、main の実行が緑。`git grep 'tool.black'` が 0 件
- Issue: #24(同じ題材の行がある)、PR #48

### R9 README と CHANGELOG の古い数と一覧を直す

- 優先: 低
- 観点: 文書
- 状態: 未着手
- 根拠: README の 4 行目は「tests 42/42 passing」という固定の画像で、実際は 120 件。ファイル一覧には `app/load_error.py` と、テスト 8 本のうち 3 本(`test_app_load_error.py`・`test_databricks_client.py`・`test_generate_events.py`)が無い。`CHANGELOG.md` の Unreleased は #34 までで、利用者に見える修正の #41・#42・#45・#47 が無い
- 直し方: テスト数の画像を消す(CI の画像がすぐ上にある)。一覧はディレクトリまでにして、ファイル名を並べない。CHANGELOG に 4 件を足す
- 完了条件: README に `42%2F42` が無く、CHANGELOG の Unreleased に 4 件の番号がある
- Issue: なし(#24 の README と CHANGELOG の行は #43・#40 で対応済み。その後の変更でまた古くなった)
