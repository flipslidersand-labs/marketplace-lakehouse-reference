# Lakehouse の処理を Bronze・Silver・Gold に分ける

- Status: Draft
- 記録日: 2026-10-11
- 対象: `marketplace-lakehouse-reference`
- 元判断の決定日・承認者: NEEDS_CONFIRMATION（元資料で確認できない項目は確定しない）

## 背景

README は marketplace データの pipeline と業務指標を medallion 構成で示している。

## 記録する判断

ローカル PySpark / Delta のリファレンスで、取込み、検証・整形、分析指標の処理を段階別に扱う。

この ADR は既存資料・コードの判断を整理した遡及記録であり、今回の整備で新しい設計を承認・実装したものではない。設計資料にある将来案の実装完了は断定しない。

## 代替案と判断の根拠

上記の根拠資料に残る理由を記録する。比較した代替案・却下理由が資料にない場合は NEEDS_CONFIRMATION とし、後から選定経緯を作らない。

`docs/technical-evaluation.md`（Architecture Decision: Medallion Architecture）に残る内容:

- 採用した理由: 顧客課題が 3 層の分離に対応する。Bronze は追跡可能性（生データを無加工で保持し、再処理と調査ができる）、Silver はデータ品質（検証・型正規化・重複排除を 1 層で行い、不正レコードは捨てず quarantine に出す）、Gold は利用（検証済みデータだけから指標を作る）を担う。
- 却下した代替案: 取込みと変換を 1 層にまとめる単層 ELT。理由は「レコードの欠落」と「不正として正しく除外したレコード」を区別できなくなるため。

この資料にあるのは上の 1 案だけで、他の代替案（例: 別のストレージ形式や処理基盤）の比較は見つからない。

## 影響と制約

各段階のスキーマと品質条件を維持する必要がある。ローカルのリファレンス結果を本番規模の性能保証にしない。

## 再検討する条件

クラウド配備、ストリーミング化、データ量・品質要件の変更。

## 確認事項

- 確認済み（実装の時期）: Bronze・Silver・Gold の実装は 2026-07-12 のコミット `1e2b0ad`（`feat: implement marketplace lakehouse reference — full end-to-end pipeline`、author は flipslidersand）が最初。これは実装が入った日であり、承認の記録ではない。
- NEEDS_CONFIRMATION: 決定当時の承認者と正式な決定日、記録した範囲での正式な採用状況（Draft のまま）。リポジトリのコミットと文書には承認の記録がない。
- 確認済み（代替案）: 単層 ELT を却下した理由は上の「代替案と判断の根拠」に記録した。
- NEEDS_CONFIRMATION: 単層 ELT 以外の代替案と却下理由。元資料に見つからない。

## 根拠・関連資料

- [README.md](../../README.md)
