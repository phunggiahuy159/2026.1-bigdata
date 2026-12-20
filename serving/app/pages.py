import streamlit as st

from serving.app import live
from serving.app.data import Repository, get_repository
from serving.app.views import (
    alert_detail,
    alert_options,
    campaign_detail,
    campaign_rows,
    domain_detail,
    domain_options,
    feed_rows,
    live_brand_rows,
    live_top_rows,
    merge_rows,
    vn_rows,
)

NOTE = "Domain hiển thị dạng vô hiệu hoá (hxxps://abc[.]com); không bấm, không mở."
FEED_LIMIT = 200


@st.cache_resource
def repository() -> Repository:
    return get_repository()


def load(fetch):
    """Gọi nguồn dữ liệu; lỗi kết nối chỉ báo chung, không in chuỗi kết nối hay mật khẩu."""
    try:
        return fetch(repository())
    except Exception as exc:  # noqa: BLE001 - pymongo có nhiều lớp lỗi, ứng dụng chỉ cần báo lỗi
        st.error(f"Không đọc được dữ liệu ({type(exc).__name__}). Thử lại sau.")
        st.stop()


def feed_page() -> None:
    st.title("Feed cảnh báo")
    st.caption(f"{NOTE} Nguồn: {repository().source}.")
    brands = load(lambda repo: repo.brands())
    left, right = st.columns(2)
    min_score = left.slider("Điểm tối thiểu", 0, 100, 50)
    brand = right.selectbox("Thương hiệu", ["(tất cả)", *brands])
    labelled_first = st.checkbox(
        "Đưa domain đã gán nhãn tay (phishing, rồi suspicious) lên đầu", value=True
    )
    alerts = load(
        lambda repo: repo.alerts(
            min_score=min_score,
            brand=None if brand == "(tất cả)" else brand,
            limit=FEED_LIMIT,
            labelled_first=labelled_first,
        )
    )
    rows = feed_rows(alerts)
    st.metric("Số cảnh báo", len(rows))
    st.dataframe(rows, hide_index=True, width="stretch")
    live_section(brands)


def live_section(brands: list[str]) -> None:
    """Số liệu live 1 giờ qua từ Redis; lỗi hay thiếu cấu hình chỉ hiện một dòng mờ."""
    if not live.live_enabled():
        return
    try:
        top = live.top_suspicious(10)
        counts = live.brand_counts(brands) if top else None
        top_rows = live_top_rows(top)
        brand_rows = live_brand_rows(counts or {})
    except Exception:  # noqa: BLE001 - phần live không bao giờ làm hỏng trang
        top_rows, brand_rows = [], []
    st.subheader("Live, 1 giờ qua (Redis)")
    if not top_rows:
        st.caption("Số liệu live chưa có.")
        return
    st.dataframe(top_rows, hide_index=True, width="stretch")
    if brand_rows:
        st.dataframe(brand_rows, hide_index=True, width="stretch")


def alert_page() -> None:
    st.title("Chi tiết cảnh báo")
    st.caption(f"{NOTE} Nguồn: {repository().source}.")
    alerts = load(lambda repo: repo.alerts(limit=100))
    options = alert_options(alerts)
    if not options:
        st.info("Chưa có cảnh báo nào.")
        return
    choice = st.selectbox("Cảnh báo (mới nhất trước)", list(options))
    alert = next(a for a in alerts if a["_id"] == options[choice])
    detail = alert_detail(alert, load(lambda repo: repo.domain(alert["domain"])))
    st.subheader(detail["domain"])
    cols = st.columns(3)
    cols[0].metric("Điểm cảnh báo", detail["score"])
    effective = detail["effective"]
    cols[1].metric("Điểm hiệu lực", "chưa có" if effective is None else effective["score"])
    cols[2].metric("Nguồn điểm", "chưa có" if effective is None else effective["source"])
    st.text(f"Thời điểm (UTC): {detail['alert_time']}")
    st.text(f"Tên đầy đủ trong chứng chỉ: {detail['fqdn'] or 'không rõ'}")
    st.text(f"Thương hiệu: {detail['brand'] or 'không rõ'}")
    st.text("Lý do: " + ", ".join(detail["reasons"]))


def domain_page() -> None:
    st.title("Chi tiết domain")
    st.caption(NOTE)
    domains = load(lambda repo: repo.domains(limit=200))
    options = domain_options(domains)
    if not options:
        st.info("Chưa có domain nào.")
        return
    choice = st.selectbox("Domain", list(options))
    doc = next(d for d in domains if d["_id"] == options[choice])
    detail = domain_detail(doc)
    st.subheader(detail["domain"])
    cols = st.columns(3)
    cols[0].metric(
        "Điểm hiệu lực",
        "chưa chấm" if detail["source"] == "none" else detail["score"],
        help=f"nguồn: {detail['source']}",
    )
    cols[1].metric(
        "Điểm speed", "chưa có" if detail["speed_score"] is None else detail["speed_score"]
    )
    cols[2].metric(
        "Điểm batch", "chưa chấm" if detail["batch_score"] is None else detail["batch_score"]
    )
    # st.text, không phải st.write: markdown có thể tự biến chuỗi giống URL thành link bấm được
    st.text(f"Thương hiệu: {detail['brand'] or 'không rõ'}")
    st.text(f"Nhãn tay: {detail['manual_label'] or 'chưa gán'}")
    st.text("Lý do: " + ", ".join(detail["reasons"]))
    st.text(f"Thấy lần đầu (UTC): {detail['first_seen'] or 'không rõ'}")
    st.text(f"Chiến dịch: {detail['campaign_id'] or 'không thuộc chiến dịch nào'}")
    st.subheader("Enrichment")
    st.json(detail["enrichment"])


def vn_page() -> None:
    st.title("Domain .vn")
    st.caption(NOTE)
    rows = vn_rows(load(lambda repo: repo.domains(limit=1000)))
    st.metric("Số domain .vn nghi vấn", len(rows))
    st.dataframe(rows, hide_index=True, width="stretch")


def merge_page() -> None:
    st.title("Gộp điểm speed và batch")
    st.caption(NOTE)
    st.caption("Điểm hiệu lực: batch ghi đè speed khi domain đã được chấm batch.")
    domains = load(lambda repo: repo.domains(limit=1000))
    labels = {
        "Tất cả": None,
        "Cả speed và batch": "both",
        "Chỉ speed (chưa chấm batch)": "speed_only",
        "Chỉ batch": "batch_only",
    }
    all_rows = merge_rows(domains)
    cols = st.columns(3)
    cols[0].metric("Domain", len(all_rows))
    cols[1].metric("Có cả hai", sum(r["Trạng thái"] == "both" for r in all_rows))
    cols[2].metric("Chưa chấm batch", sum(r["Trạng thái"] == "speed_only" for r in all_rows))
    choice = st.selectbox("Hiển thị", list(labels))
    rows = merge_rows(domains, status=labels[choice])
    if not rows:
        st.info("Không có domain nào khớp.")
        return
    st.dataframe(rows, hide_index=True, width="stretch")


def campaign_page() -> None:
    st.title("Chiến dịch")
    st.caption(NOTE)
    campaigns = load(lambda repo: repo.campaigns(limit=200))
    if not campaigns:
        st.info("Chưa có chiến dịch nào (job batch_graph chưa chạy hoặc chưa đồng bộ).")
        return
    st.metric("Số chiến dịch (lần chạy mới nhất)", len(campaigns))
    st.dataframe(campaign_rows(campaigns), hide_index=True, width="stretch")
    ids = [c["_id"] for c in campaigns]
    choice = st.selectbox("Chi tiết chiến dịch", ids)
    detail = campaign_detail(next(c for c in campaigns if c["_id"] == choice))
    st.text(f"Chạy ngày: {detail['run_date']}")
    st.text("Thương hiệu: " + (", ".join(detail["brands"]) or "không rõ"))
    st.text("IP chung: " + (", ".join(detail["shared_ips"]) or "không có"))
    st.text("Nameserver chung: " + (", ".join(detail["shared_nameservers"]) or "không có"))
    st.text("ASN: " + (", ".join(map(str, detail["asns"])) or "không có"))
    st.text("Domain trong chiến dịch:")
    st.dataframe({"Domain": detail["domains"]}, hide_index=True, width="stretch")
