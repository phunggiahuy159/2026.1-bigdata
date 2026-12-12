from jobs.batch_ml.sblabels import sb_labels

CSV = """domain,label,label_source,labeled_ts,confidence,threats
bad.example,phishing,safe_browsing,1781200000000,1.0,SOCIAL_ENGINEERING
ok.example,benign,safe_browsing,1781200000000,0.7,
bad.example,phishing,safe_browsing,1781200000000,1.0,MALWARE
odd.example,suspicious,safe_browsing,1781200000000,0.5,
other.example,phishing,manual,1781200000000,1.0,
"""


def test_sb_labels_keeps_valid_safe_browsing_rows_once(spark, tmp_path):
    f = tmp_path / "sb.csv"
    f.write_text(CSV)
    rows = {r.registered_domain: r for r in sb_labels(spark, str(f)).collect()}
    assert set(rows) == {"bad.example", "ok.example"}
    assert rows["bad.example"].label == "phishing" and rows["bad.example"].confidence == 1.0
    assert rows["ok.example"].label_source == "safe_browsing"
    assert rows["bad.example"].labeled_ts.year == 2026
